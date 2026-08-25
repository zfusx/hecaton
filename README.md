<p align="center">
  <img src="docs/assets/hecaton-logo.jpeg" alt="Hecaton, a hundred-handed execution platform" width="960">
</p>

# Hecaton

> A hundred hands for concurrent Codex execution.

Hecaton is a durable, bounded Go control plane for the OpenAI Codex CLI. It
turns `codex exec` into an authenticated job service with admission control,
worker concurrency, persistent state, cancellation, event streaming, and
capacity reporting.

The name comes from the Greek *hekaton*—“one hundred”—and the hundred-handed
giants of Greek mythology.

Hecaton does **not** fork or reimplement Codex. Codex remains the execution
engine; Hecaton provides the service layer around it.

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

The current implementation is deliberately single-node. One process owns the
file store, bounded queue, and worker pool. [`QUEUE_CONTRACT.md`](QUEUE_CONTRACT.md)
defines the lease, heartbeat, fencing, retry, and dead-letter semantics needed
for a future shared queue, but those distributed guarantees are not implemented
yet.

## Features

- Bearer-authenticated REST API with constant-time token comparison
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

Hecaton is an **experimental, production-shaped single-node service**. Its
correctness and restart behavior have strong automated coverage, but it is not
yet a distributed queue or a multi-tenant security boundary.

| Test | Result |
| --- | --- |
| Fake-runner control plane | About 80–83 durable jobs/s across the post-fix benchmark matrix |
| Event-heavy fake workload | Up to 745.8 persisted events/s at 16 workers |
| Concurrent HTTP admission | 171.784 ms submit p95 at 256 simultaneous fake clients |
| Real Luna burst | 50/50 exact successes through four workers; queue depth peaked at 46 |
| Real Luna burst latency | 21.936 s drain; 18.700 s queue-wait p95 |
| Restart replay after real burst | 51/51 jobs, including warm-up, replayed successfully |

The real burst was a short, deterministic, no-tool workload—not a sustained
coding benchmark. It consumed 480,261 input-plus-output tokens, and only one of
50 identical burst jobs reported a prompt-cache read. Treat upstream prompt
caching as an optimization, not as response caching or request coalescing.

See [`docs/BENCHMARK.md`](docs/BENCHMARK.md) and
[`docs/CAPACITY.md`](docs/CAPACITY.md) for the workload definitions, numbers,
and claim boundaries.

## Requirements

- Go 1.24 or newer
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

The full request, response, error, and SSE contract is documented in
[`API_CONTRACT.md`](API_CONTRACT.md).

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

- Single process and single-node file store
- No lease-based multi-replica workers yet
- No built-in retry policy or dead-letter queue
- No application-level result cache or in-flight request coalescing
- No per-tenant quotas, billing, or fairness scheduler
- No container or microVM isolation
- Create-journal compaction is still required for long-running production use

## Development

```bash
go fmt ./...
go vet ./...
go test -race -count=1 ./...
go build -trimpath ./cmd/codex-gateway
go build -trimpath ./cmd/reliability-harness
```

The integration suite uses fake runners and does not call a live model.

## Documentation

- [`API_CONTRACT.md`](API_CONTRACT.md) — REST and SSE behavior
- [`QUEUE_CONTRACT.md`](QUEUE_CONTRACT.md) — proposed distributed queue contract
- [`docs/BENCHMARK.md`](docs/BENCHMARK.md) — fake-runner benchmark methodology
- [`docs/CAPACITY.md`](docs/CAPACITY.md) — concurrency and quota planning

## License

No license has been selected yet. Public visibility alone does not grant reuse
rights; add an explicit license before treating Hecaton as open-source software.
