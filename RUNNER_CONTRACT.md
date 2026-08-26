# Runner Contract

This document freezes the execution-runner boundary used by Hecaton. The Go
control plane owns admission, leases, persistence, cancellation, and public API
behavior. A runner owns exactly one Codex attempt inside the workspace supplied
by Manager.

## Stable default

`CODEX_RUNNER=exec` is the default. It invokes `codex exec --json --ephemeral`
once per attempt and reads the authoritative final answer from
`--output-last-message`. This path is the production-shaped baseline and the
operator rollback target.

`CODEX_RUNNER=app-server` is an explicit experimental alternative. It invokes
the official `codex app-server` command over local stdio only. It must never
start or expose an App Server WebSocket or Unix-socket listener.

Hecaton does not automatically retry a failed App Server attempt with `exec`.
That could execute model and tool side effects twice. Fallback means an
operator changes `CODEX_RUNNER` and restarts before admitting later work.

## Capability matrix

| Capability | `exec` | experimental `app-server` |
| --- | --- | --- |
| Stability | default, production-shaped | upstream command and protocol are experimental |
| Process isolation | one subprocess group per attempt | one subprocess group and one connection per attempt |
| Conversation lifetime | one ephemeral prompt | one ephemeral thread with one turn |
| Final result | dedicated final-message file | authoritative completed agent-message item |
| Progress | Codex JSONL events | typed JSON-RPC turn/item notifications |
| Incremental assistant text | not authoritative | typed `item/agentMessage/delta` notifications |
| Resume, steer, approvals | unavailable | protocol supports them, adapter intentionally does not |
| Server-initiated requests | none | possible; adapter rejects them closed |
| Transport | child stdin/stdout | newline-delimited JSON over child stdin/stdout |
| Remote listener | none | forbidden by this contract |

The experimental adapter is useful because typed events can support future
truthful streaming, usage accounting, and conversation features. Those
features are not added to the public API by selecting the runner.

## Attempt lifecycle

Both runners must:

1. receive only the dedicated Codex environment allowlist;
2. operate only in Manager's attempt-scoped workspace;
3. honor `read-only` or `workspace-write`, never `danger-full-access`;
4. use `approvalPolicy=never` and fail rather than wait for human input;
5. apply line, event-count, result-size, and job-time limits;
6. persist runner events only through the supplied fenced callback;
7. terminate the entire subprocess group when the context is canceled; and
8. return one final string or an error, never both a success and a failure.

The App Server adapter performs `initialize`/`initialized`, `thread/start`, and
`turn/start`; waits for `turn/completed`; takes the last completed
`agentMessage` as the authoritative result; and then terminates the per-attempt
server. Its thread is ephemeral and is not reused across jobs or replicas.

Any malformed JSON, oversized protocol line or result, JSON-RPC error,
unexpected response, server-initiated request, failed/interrupted turn,
premature EOF, or missing final agent message fails the attempt. Hecaton must
not approve a command, tool, MCP, elicitation, or credential request on behalf
of a client.

## Isolation and compatibility boundary

App Server is a rich-client protocol, not a stronger sandbox. Per-attempt
processes prevent one connection, in-memory thread, or protocol failure from
being shared by concurrent jobs, but filesystem, network, kernel, and
credential isolation still require an outer container or microVM for
mutually-untrusted tenants.

The adapter uses only the stable protocol fields needed for a single text turn
and does not opt into `experimentalApi`. A Codex CLI upgrade must pass the fake
protocol suite and a separately authorized canary before the experimental
runner can be used. Protocol-version skew is a runner failure, never a reason
to weaken validation or silently switch runners.

Primary reference: [OpenAI Codex App Server documentation](https://learn.chatgpt.com/docs/app-server).
