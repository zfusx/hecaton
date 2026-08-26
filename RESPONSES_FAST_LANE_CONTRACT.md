# Responses Fast-Lane Contract

## Status and objective

This contract freezes T-034 before implementation. It defines an opt-in,
answer-only execution lane that can hold 200 simultaneous OpenAI Responses
requests without starting one Codex subprocess per request or waiting in an
application queue. It does not replace Hecaton's durable coding-agent path.

The local certificate target is one gateway constrained to 4 vCPU and 8 GB.
It proves Hecaton admission, proxying, streaming, cancellation, and resource
behavior against a deterministic fake upstream. It does not prove an OpenAI
project's request/token quota, model latency, availability, answer quality, or
cost ceiling.

T-035 implements the internal client side of this contract behind
`internal/responses.Upstream`: file-projected credential validation, one shared
pooled transport, immediate bounded admission, bounded validated JSON, and a
complete-event typed SSE relay with cancellation and redacted failures. It is
wired into the public handler by T-036 behind exact fail-closed hybrid startup.
Validated non-idempotent JSON/SSE uses the direct client; idempotent requests
remain durable. Durable mode reads no direct credential and remains the
default. T-037 now certifies the portable 200-client handler/resource harness;
T-038 certifies the exact 4-vCPU/8-GB cgroup and process-RSS envelope in a
credential-free scratch container with one reproducible, checksummed runner.

## Execution lanes

| Lane | Use | Local execution | Durability |
| --- | --- | --- | --- |
| direct Responses | answer-only `POST /v1/responses` | one bounded HTTP request and optional SSE stream | no Hecaton job, queue, replay, or result record |
| durable Codex | requests needing Hecaton idempotency or native `/v1/jobs` | Manager, QueueStore, workspace, selected Codex runner | durable job, events, cancellation, and replay |

`RESPONSES_MODE=durable` is the default and preserves the T-032 behavior
exactly. `RESPONSES_MODE=hybrid` is an explicit opt-in. In hybrid mode:

1. a valid limited Responses request without `Idempotency-Key` is eligible for
   the direct lane;
2. `Idempotency-Key` selects the durable Codex lane because Hecaton can preserve
   its existing replay/conflict contract there;
3. unsupported request fields fail validation before routing;
4. a missing or unready direct upstream makes readiness fail closed; and
5. direct admission or upstream failure never falls back to Codex, because an
   ambiguous upstream request may already have consumed quota or produced side
   effects.

The direct lane is intentionally not selectable from `POST /v1/jobs`.
`CODEX_RUNNER=exec` remains the stable default for the durable lane, and the
experimental App Server boundary in `RUNNER_CONTRACT.md` is unchanged.

Every Responses result adds `X-Hecaton-Execution-Lane: direct` or
`X-Hecaton-Execution-Lane: durable`. Clients that require persistence should
send `Idempotency-Key` or use the native jobs API.

## Direct request contract

The public request remains the limited T-032 shape:

```json
{
  "model": "gpt-5.6-luna",
  "input": "Explain generation-fenced leases.",
  "stream": true
}
```

Only required string `model`, required nonblank string `input`, and optional
boolean `stream` are accepted. Body, model, and prompt limits remain those in
`API_CONTRACT.md`. Arrays, tools, files, images, audio, background mode,
conversation state, custom storage, sampling, cache controls, metadata, and
all other fields fail closed as `400 unsupported_parameter`.

The direct client constructs a new upstream JSON object from the validated
fields; it never forwards arbitrary client JSON or headers. It adds
`store:false` so a direct response is not presented as a Hecaton-durable or
retrievable object. It forwards the requested model and input without a hidden
Codex prompt or tool loop. `stream` is preserved exactly.

Hecaton does not cache, coalesce, or retry direct requests. Two identical
requests are two upstream model calls. OpenAI prompt caching, when applicable,
is an upstream optimization and is not answer caching.

## Immediate admission and fairness boundary

The direct lane uses one process-wide nonblocking semaphore. Its configured
limit defaults to 200 and is valid from 1 through 1024. Acquiring a slot never
waits: an available slot proceeds immediately; otherwise Hecaton returns
`429 fast_lane_full` with `Retry-After: 1`. A rejected request is never placed
in Manager, QueueStore, a channel, a retry heap, or an HTTP-client wait queue.

The shared HTTP transport must permit at least the configured number of
connections/streams to the one upstream. It uses connection reuse and bounded
idle pools, but `MaxConnsPerHost` must not be lower than the admission limit.
Database transactions and filesystem work are forbidden while a direct
request is in flight.

The initial boundary is 200 concurrent authenticated clients under one trusted
service identity. Per-tenant credentials, hard fairness, spend allocation, and
mutually untrusted tenant isolation remain separate production requirements.
The global limit prevents resource exhaustion but does not stop one authorized
client from consuming every slot.

## Upstream client and security boundary

One immutable client and one shared `http.Transport` serve all direct requests.
The production upstream is exactly `https://api.openai.com/v1/responses`.
Tests may inject a loopback fake upstream through an internal constructor;
runtime configuration must not create an arbitrary client-controlled URL or
SSRF surface.

The future runtime reads the direct-lane OpenAI credential only from
`RESPONSES_OPENAI_API_KEY_FILE`. The file is an absolute, owner-readable
regular file with no group/world permissions and a maximum size of 16 KiB. A
loader may remove one projection-added final LF or CRLF only. The value must
never enter environment examples, command arguments, logs, errors, metrics,
events, job state, evidence, or responses. Readiness validates the configured
file and client structure without making a model or metadata request.

The upstream request receives only these generated headers:

- `Authorization: Bearer <projected credential>`;
- `Content-Type: application/json`;
- `Accept: application/json` or `text/event-stream`; and
- a generated bounded request identifier that contains no tenant data.

Client authorization, cookies, forwarding headers, trace baggage, and
arbitrary OpenAI headers are never relayed upstream. Response headers are
allowlisted to content type, request ID, processing time, retry guidance, and
rate-limit observations. Organization/project identifiers, cookies, and
unrecognized headers are not returned.

Transport limits are frozen as bounded configuration rather than per-request
clients: 5-second dial and TLS-handshake limits, 30-second response-header
limit, 90-second idle-connection limit, and a 15-minute whole-request context
deadline by default. The request deadline is configurable from 1 second to 30
minutes. No automatic redirect, proxy-from-environment, or request retry is
allowed.

## Response and streaming behavior

For non-streaming success, Hecaton passes through the upstream status and JSON
body after enforcing the configured total response limit. It does not rewrite
the response ID, model, output, usage, status, or error object.

For streaming success, Hecaton sends `text/event-stream` immediately after
upstream headers and copies official typed SSE events in order, flushing after
each complete event. It does not buffer the whole response or synthesize text
deltas. One SSE event is bounded by the configured event limit; an oversized
or malformed upstream event terminates the stream and increments a classified
failure counter. Once downstream headers are sent, an error cannot be replaced
with a JSON status response.

Client disconnect and server shutdown cancel the upstream request context and
release the slot only after the transport returns. This is transport
cancellation, not a guarantee that upstream generation or billing stopped.
Background responses and `POST /responses/{id}/cancel` are out of scope.

Upstream HTTP errors retain their status and bounded OpenAI error body when
safe. Before upstream headers, local failures use the Responses error envelope:

| Condition | HTTP | Code |
| --- | ---: | --- |
| direct slots full | 429 | `fast_lane_full` |
| upstream dial/TLS/connection failure | 502 | `upstream_unavailable` |
| upstream response-header/body deadline | 504 | `upstream_timeout` |
| upstream body exceeds non-stream limit | 502 | `upstream_response_too_large` |
| malformed or wrong upstream content type | 502 | `invalid_upstream_response` |
| service shutting down | 503 | `service_unavailable` |

No error includes the credential, upstream response fragments, prompt, input,
or transport URL. Exact upstream request IDs may be exposed for operator and
OpenAI support correlation.

## Observability

The direct lane adds aggregate metrics only:

- admitted, completed, canceled, rejected, timed out, and failed totals;
- current and configured maximum in-flight requests;
- request duration and admit-to-upstream-arrival histograms;
- upstream status class and observed rate-limit totals; and
- streamed bytes and bounded response bytes.

Metrics and ordinary logs contain no prompt, output, bearer token, credential
path, model-generated content, or complete upstream header set. The direct
lane does not write prompts or results to FileStore or PostgreSQL.

Readiness in durable mode is unchanged. Hybrid readiness requires the durable
lane and the direct client boundary to be ready; it performs no live upstream
request. Health remains process liveness only.

## Rollout and rollback

Implementation is additive and opt-in:

1. ship with `RESPONSES_MODE=durable`;
2. pass deterministic fake upstream contract, race, cancellation, and resource
   tests;
3. pass the disposable 4-vCPU/8-GB certificate;
4. require separate approval before installing a credential, calling a live
   model, deploying hybrid mode, or running a paid load test; and
5. roll back by draining direct requests and restarting with
   `RESPONSES_MODE=durable`.

Changing modes never transfers state because direct requests have no Hecaton
durable record. Shutdown stops new direct admission, cancels in-flight direct
contexts, waits within the service shutdown bound, then closes idle transport
connections. No automatic dual execution or fallback is permitted.

## 200-user certificate

The deterministic certificate uses a disposable gateway container constrained
to 4 CPUs and 8 GB plus a separate fake upstream. The fake upstream blocks each
request at a barrier until all 200 are simultaneously present, then releases
bounded valid JSON/SSE responses.

All gates must pass in one reproducible run:

- 200 clients start together and 200/200 reach the fake upstream concurrently;
- all 200 acquire direct slots without application-side waiting or QueueStore
  writes, and admit-to-upstream-arrival p95 is at most 250 ms with maximum at
  most 1 second;
- exactly 200 upstream calls occur, with no retry, duplicate, Codex child
  process, workspace, job, or persisted event;
- all admitted clients complete with the expected JSON or ordered SSE result,
  and there are zero internal 429, 5xx, race, deadlock, data-corruption, or
  goroutine-panic outcomes;
- while the 200 slots are held, request 201 receives `429 fast_lane_full`
  within 250 ms and never reaches the upstream;
- cancellation frees its slot and aborts the matching fake-upstream context;
- gateway peak RSS stays below 4 GB inside the 8-GB limit, it is not OOM-killed,
  and container CPU never exceeds the enforced 4-CPU allocation;
- file descriptors and goroutines are recorded at baseline, peak, and after
  drain; after drain they return to baseline plus bounded transport/server
  pools; and
- readiness passes before and after, aggregate counters reconcile exactly, and
  the evidence records versions, limits, commands, timings, resource samples,
  and checksums.

The certificate must run with fake OpenAI and fake Codex only. A passing local
certificate may be described as “Hecaton supports 200 simultaneous direct
Responses connections in the tested 4-vCPU/8-GB envelope.” It must not be
described as 200 guaranteed simultaneous OpenAI generations until a separately
approved account-quota and paid-response test passes.

T-037 slice 1 implements the always-on real-client JSON barrier portion. Five
local race runs each observed exactly 200 simultaneous fake-upstream calls,
200/200 completion after release, and immediate pre-transport rejection of
request 201. T-037 slice 2 drives 100 JSON and 100 typed SSE clients through
the public Hecaton handler and observes all 200 simultaneously inside a
capacity-aware fake upstream. It verifies direct-lane status, ordered events,
exact 100/100/200 completion, immediate HTTP rejection of request 201, and
zero Manager queue lifecycle. T-037 slice 3 cancels a held public streaming
request, observes exact upstream-context cancellation and slot reuse, and uses
a sentinel Runner plus dedicated data root to require zero durable jobs,
Runner invocations, or workspace entries in both public tests. T-037 slice 4
adds portable measurements around the same 200 held public connections. Five
race runs record file descriptors at 7/409/7, goroutines at 4/1007/4, and Go
heap-in-use at 1.00-2.75/9.01-10.25/4.33-5.46 MiB for baseline/peak/drain.
All local harness gates pass and T-037 is complete. T-038 slice 1 runs that
public barrier in a credential-free scratch container with exact four-CPU and
8-GiB cgroup limits. It validates the limits in-test, records process RSS plus
cgroup memory/CPU/OOM state, admits and completes 200/200, and reports a
24.0-MiB RSS high-water with zero OOM events. T-038 slice 2 adds and executes
the final `tools/responses-certificate/run.sh` boundary. Its successful run
records Go/Docker/source versions, exact commands and limits, full fake-only
module/format/vet/race/build results, readiness before and after, exact
100-JSON/100-SSE/200-total reconciliation, cancellation, cgroup/RSS/FD/
goroutine/heap samples, and verified SHA-256 manifests. Under exact four-CPU
and 8-GiB cgroups, p95/max arrival was 59.864/60.093 ms, request 201 was
rejected in 101.375 microseconds, RSS high-water was 25.9 MiB, cgroup memory
peak was 22.9 MiB, and OOM/OOM-kill counters were zero. T-038 and the local
certificate are complete.

Primary API reference: [OpenAI Create a model response](https://developers.openai.com/api/reference/cli/resources/responses/methods/create).
