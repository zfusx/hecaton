<p align="center">
  <img src="docs/assets/hecaton-logo.jpeg" alt="Hecaton, a hundred-handed execution platform" width="960">
</p>

# Hecaton

[![CI](https://github.com/zfusx/hecaton/actions/workflows/ci.yml/badge.svg)](https://github.com/zfusx/hecaton/actions/workflows/ci.yml)
[![Secret scanning](https://github.com/zfusx/hecaton/actions/workflows/security.yml/badge.svg)](https://github.com/zfusx/hecaton/actions/workflows/security.yml)

> A hundred hands for concurrent Codex execution.

Hecaton is a durable, bounded Go control plane for the OpenAI Codex CLI. It
turns `codex exec` into an authenticated job service with admission control,
worker concurrency, persistent state, cancellation, event streaming, and
capacity reporting.

The name comes from the Greek *hekaton*—“one hundred”—and the hundred-handed
giants of Greek mythology.

Hecaton does **not** fork or reimplement Codex. Codex remains the execution
engine; Hecaton provides the service layer around it.

`codex exec` remains the stable default runner. An opt-in, process-isolated
App Server stdio adapter is experimental; it creates one ephemeral thread per
job and never exposes App Server as a network service. See
[`RUNNER_CONTRACT.md`](RUNNER_CONTRACT.md) for the capability and safety
boundary.

## Why Hecaton?

`codex exec` is excellent at running one autonomous coding task. A shared
service needs additional guarantees:

- reject excess work instead of exhausting the host;
- accept duplicate requests safely;
- persist accepted jobs before acknowledging them;
- survive process restarts without losing queued work;
- expose ordered progress events and terminal results;
- cancel both waiting and running jobs;
- keep each task in a separate workspace;
- make worker, queue, quota, and budget limits visible.

Hecaton supplies those guarantees while keeping the Codex runtime replaceable
and independently upgradeable.

## Architecture

```text
                                  +----------------------+
client --> HTTP API --> admission | durable job + events |
             |             |      +----------------------+
             |             v                 ^
             |        bounded queue          |
             |             |                 |
             |             v                 |
             +------> Go worker pool --------+
                           |
                           v
                 isolated job workspace
                           |
                           v
                    codex exec --json
                           |
                           v
                         OpenAI
```

FileStore remains the dependency-free single-node default. An opt-in PostgreSQL
backend implements shared generation-fenced leases for multiple API and worker
replicas. [`QUEUE_CONTRACT.md`](QUEUE_CONTRACT.md) defines those lease,
heartbeat, fencing, retry, and dead-letter semantics. The disposable
multi-replica proof passes; production HA still requires database failover,
partition, restart, and soak certification.

## Features

- Bearer-authenticated REST API with constant-time token comparison
- Limited OpenAI-compatible text `POST /v1/responses`, including typed SSE
- Bounded admission queue with explicit HTTP `429` backpressure
- Configurable Go worker pool launching independent Codex processes
- File-backed job snapshots and append-only ordered event logs
- Group-committed, checksummed create journal for durable acceptance
- Idempotency keys that prevent duplicate execution
- Server-Sent Events (SSE) with replay and sequence-based deduplication
- Queued and running job cancellation
- Startup recovery for interrupted and queued jobs
- Per-job generated workspaces with optional template seeding
- API-key and dedicated Codex-subscription authentication modes
- Prometheus-format service metrics and deterministic capacity estimates
- Bounded prompts, runtime, output, event lines, and retained event counts

## Status and measured results

Hecaton is an **experimental, production-shaped execution service**. Its local
durability and PostgreSQL lease paths have strong automated coverage, but it is
not yet certified for production HA or as a multi-tenant security boundary.

| Test | Result |
| --- | --- |
| Fake-runner control plane | About 80–83 durable jobs/s across the post-fix benchmark matrix |
| Event-heavy fake workload | Up to 745.8 persisted events/s at 16 workers |
| Concurrent HTTP admission | 171.784 ms submit p95 at 256 simultaneous fake clients |
| Verified local Responses peak | 200/200 simultaneous clients on 4 vCPU/8 GiB; 25.9 MiB RSS high-water |
| Verified real OpenAI Responses peak | 100/100 exact Luna responses: 50 JSON, 50 SSE, no 429/5xx |
| Real Responses latency | 2.961 s burst wall time; 2.142/2.546/2.822 s total p50/p95/p99 |
| Real Responses host cost | 0.215 CPU-seconds; 5.95% of one core average; 22.19 MiB RSS high-water |
| Durable `codex exec` Luna burst | 50/50 exact successes through four workers; queue depth peaked at 46 |
| Durable burst latency and replay | 21.936 s drain; 18.700 s queue-wait p95; 51/51 jobs replayed |

The verified performance peak is **200 simultaneous local Responses clients**
with a fake upstream and **100 simultaneous clients against the real OpenAI
Responses API**. The real direct burst completed all 100 unique, short-answer
requests in 2.961 seconds, consumed 3,511 total tokens, and reported zero cached
input tokens. It proves the measured Hecaton host cost and this project's
short-burst behavior—not sustained throughput, large-output performance, or a
universal OpenAI concurrency guarantee.

The older durable `codex exec` burst was also a short, deterministic, no-tool
workload—not a sustained coding benchmark. It consumed 480,261 input-plus-output
tokens, and only one of 50 identical burst jobs reported a prompt-cache read.
Treat upstream prompt caching as an optimization, not as response caching or
request coalescing.

### Help us find the next verified peak

We welcome a community-run **8-vCPU/16-GiB real-API capacity certificate**.
The maintainers do not currently have the budget to fund a larger paid OpenAI
load test, so the maximum real concurrency above 100 remains unknown.

If you have an authorized test host and your own funded OpenAI API project,
please test in bounded stages, use unique requests, disable retries, set a hard
spend limit, and stop on unexpected errors or resource pressure. Never share or
commit an API key. A useful report includes the exact Hecaton commit, model and
account limits, request/output profile, admitted and completed counts,
p50/p95/p99 latency, 429/5xx totals, token usage, CPU, RSS, descriptors, and
connections. Open an issue or pull request with redacted, reproducible evidence.
The detailed certificate checklist is in [`docs/CAPACITY.md`](docs/CAPACITY.md).

See [`docs/BENCHMARK.md`](docs/BENCHMARK.md) and
[`docs/CAPACITY.md`](docs/CAPACITY.md) for the workload definitions, numbers,
and claim boundaries.

## Requirements

- Go 1.25 or newer
- A compatible `codex` CLI available on `PATH`
- Either:
  - a dedicated authenticated Codex home; or
  - an OpenAI API key supplied at runtime through a secret manager

Never place credentials in this repository, a job prompt, or a job workspace.

## Quick start

Run the tests and build Hecaton:

```bash
go test -race ./...
go build -trimpath -o ./bin/hecaton ./cmd/codex-gateway
```

For a local subscription-authenticated instance, make sure the Codex CLI is
already authenticated, then start the gateway with a fresh client token:

```bash
export GATEWAY_API_TOKEN="$(openssl rand -hex 32)"
export CODEX_AUTH_MODE=subscription
./bin/hecaton
```

The default listener is `127.0.0.1:8080`, with four workers and 256 queue
slots. Production credentials should be injected by a secret manager or
systemd credentials rather than exported from an interactive shell.

FileStore remains the zero-configuration default. An opt-in PostgreSQL backend
now provides shared generation-fenced leases for multiple gateway replicas; it
requires the reviewed operator migration, an absolute secret-projected DSN file,
and an explicit connection budget. Hecaton never migrates, dual-writes, or
falls back automatically. The disposable two-replica proof is complete, but a
production HA claim still requires database failover, partition, restart, and
prolonged-soak certification.

Submit a job:

```bash
curl --fail-with-body \
  --request POST http://127.0.0.1:8080/v1/jobs \
  --header "Authorization: Bearer ${GATEWAY_API_TOKEN}" \
  --header 'Content-Type: application/json' \
  --header 'Idempotency-Key: example-001' \
  --data '{
    "prompt": "Inspect the repository and run its tests.",
    "sandbox": "workspace-write"
  }'
```

The response is the accepted job object. Use its `id` to read state or stream
events:

```bash
curl --fail-with-body \
  --header "Authorization: Bearer ${GATEWAY_API_TOKEN}" \
  http://127.0.0.1:8080/v1/jobs/JOB_ID

curl --no-buffer --fail-with-body \
  --header "Authorization: Bearer ${GATEWAY_API_TOKEN}" \
  http://127.0.0.1:8080/v1/jobs/JOB_ID/events
```

OpenAI SDKs can use the limited text-only Responses façade by setting their
base URL to Hecaton's `/v1` path. The façade accepts only `model`, string
`input`, and optional `stream`; unsupported Responses fields fail explicitly.

```bash
curl --fail-with-body \
  --request POST http://127.0.0.1:8080/v1/responses \
  --header "Authorization: Bearer ${GATEWAY_API_TOKEN}" \
  --header 'Content-Type: application/json' \
  --data '{
    "model": "gpt-5.6-luna",
    "input": "Inspect the repository and summarize its test failures."
  }'
```

The full request, response, error, and SSE contract is documented in
[`API_CONTRACT.md`](API_CONTRACT.md).

`RESPONSES_MODE=durable` is the default and uses the normal job lifecycle.
Exact opt-in `hybrid` sends validated requests without `Idempotency-Key`
through one bounded pooled HTTP/SSE client; idempotent requests remain durable.
Hybrid startup requires an owner-only secret projection named by
`RESPONSES_OPENAI_API_KEY_FILE`. Hecaton does not retry, cache, coalesce, or
fall back across lanes. The portable 200-client fake-upstream harness passes;
the Docker-constrained certificate also passes with 200/200 clients on exactly
4 vCPU and 8 GiB, 25.9 MiB process RSS high-water, and zero OOM events. This
proves Hecaton's local connection envelope. A separate native-host real-API
burst passed 100/100 unique Luna requests with 2.546-second total p95 latency,
0.215 CPU-seconds, and 22.19 MiB RSS high-water. Upstream OpenAI quota, model
latency, availability, answer quality, and cost remain independent limits.

## Authentication modes

### Subscription mode

Set `CODEX_AUTH_MODE=subscription` and point `CODEX_HOME` at a dedicated,
already-authenticated Codex home. This mode is appropriate for one owner or a
controlled internal service. Subscription usage limits are not a scalable API
capacity contract.

### API mode

Set `CODEX_AUTH_MODE=api` and inject `OPENAI_API_KEY` only into the service
process. API mode is the recommended foundation for a multi-user service
because projects, budgets, usage, and quota can be managed independently.

## Configuration

Copy [`.env.example`](.env.example) as a reference; Hecaton reads environment
variables directly and does not load `.env` files itself.

| Variable | Default | Purpose |
| --- | ---: | --- |
| `LISTEN_ADDR` | `127.0.0.1:8080` | HTTP listener |
| `GATEWAY_API_TOKEN` | required | Client bearer token |
| `WORKER_CONCURRENCY` | `4` | Maximum active Codex jobs |
| `QUEUE_CAPACITY` | `256` | Maximum admitted jobs waiting or reserved |
| `JOB_TIMEOUT` | `30m` | Per-job execution deadline |
| `DATA_DIR` | `./var` | Durable job and event storage |
| `CODEX_BIN` | `codex` | Codex executable path |
| `CODEX_RUNNER` | `exec` | `exec` or experimental `app-server` |
| `CODEX_MODEL` | Codex default | Optional service-wide model override |
| `CODEX_AUTH_MODE` | `subscription` | `subscription` or `api` |
| `CODEX_HOME` | `~/.codex` | Dedicated Codex state directory |
| `JOB_TEMPLATE_DIR` | empty | Optional template copied into each workspace |

Additional size, quota, and capacity controls are listed in
[`.env.example`](.env.example).

## API overview

| Method | Route | Purpose |
| --- | --- | --- |
| `POST` | `/v1/jobs` | Admit a job |
| `POST` | `/v1/responses` | Create a limited text response through the job queue |
| `GET` | `/v1/jobs/{id}` | Read job state and result |
| `DELETE` | `/v1/jobs/{id}` | Cancel a queued or running job |
| `GET` | `/v1/jobs/{id}/events` | Replay and stream ordered SSE events |
| `GET` | `/v1/capacity` | Calculate the current throughput bottleneck |
| `GET` | `/metrics` | Read Prometheus-format service metrics |
| `GET` | `/healthz` | Process liveness |
| `GET` | `/readyz` | Store and Codex-runtime readiness |

All `/v1/*` routes and `/metrics` require bearer authentication. Health and
readiness endpoints intentionally return minimal unauthenticated data.

## Caching and duplicate requests

Hecaton does not currently implement a response cache. Identical prompts with
different idempotency keys create independent Codex jobs and may produce
different answers.

Reusing the same idempotency key with the same request returns the original job
without running Codex again. Reusing it with a different request returns a
conflict. This is duplicate-submission protection, not semantic caching.

## Security boundaries

- Codex is limited to `read-only` or `workspace-write`; Hecaton never requests
  `danger-full-access`.
- Every job receives a separate generated workspace.
- Credentials are inherited only by the Codex child process and are not copied
  into workspaces or API responses.
- Limits are applied to request bodies, prompts, JSONL event lines, results,
  retained events, execution time, queue depth, and worker count.
- Loopback-only insecure mode requires an explicit opt-in and cannot bind to a
  non-loopback address.

A generated workspace and Codex sandbox reduce accidents; they are **not** a
hard isolation boundary for mutually untrusted tenants. Use containers or
microVMs, per-tenant credentials, network policy, and a shared durable queue
before offering an untrusted public execution service.

## Current limitations

- FileStore is single-node; PostgreSQL production HA is not yet certified
- No configurable application retry policy or operator dead-letter API
- No application-level result cache or in-flight request coalescing
- The Responses façade is text-only and does not expose tools or multimodal IO
- The App Server runner is experimental and limited to one ephemeral text turn
- No per-tenant quotas, billing, or fairness scheduler
- No container or microVM isolation
- Create-journal compaction is still required for long-running production use

## Development

```bash
go mod verify
unformatted="$(git ls-files -z -- '*.go' | xargs -0 gofmt -l)"
test -z "${unformatted}"
go vet ./...
go test -race -count=1 ./...
go build -trimpath ./cmd/codex-gateway
go build -trimpath ./cmd/reliability-harness
```

The integration suite uses fake runners and does not call a live model. The
default CI workflow runs the commands above on pull requests and `main`, with
automatic Go toolchain switching and live/PostgreSQL credential inputs
disabled. A separate weekly and change-triggered security workflow checks the
repository with Gitleaks and its full history with TruffleHog. Actions and
official scanner images are immutable-pinned; checkout credentials are not
persisted, and workflow permissions are read-only.

## Documentation

- [`API_CONTRACT.md`](API_CONTRACT.md) — REST and SSE behavior
- [`QUEUE_CONTRACT.md`](QUEUE_CONTRACT.md) — accepted distributed queue contract
- [`RUNNER_CONTRACT.md`](RUNNER_CONTRACT.md) — runner capabilities and isolation
- [`docs/BENCHMARK.md`](docs/BENCHMARK.md) — fake-runner benchmark methodology
- [`docs/CAPACITY.md`](docs/CAPACITY.md) — concurrency and quota planning

## License

No license has been selected yet. Public visibility alone does not grant reuse
rights; add an explicit license before treating Hecaton as open-source software.
