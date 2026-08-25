# API Contract

## Status and common rules

| Field | Value |
| --- | --- |
| API status | experimental v1 |
| Contract owner | Hecaton maintainers |
| Local base URL | `http://127.0.0.1:8080` |
| Content type | `application/json` except SSE and metrics |

All `/v1/*` and `/metrics` routes require a constant-time validated bearer
token. `/healthz` and `/readyz` are unauthenticated and contain no sensitive
data. Authentication may be disabled only when the process binds to a loopback
address and `ALLOW_INSECURE_LOOPBACK=true`.

```http
Authorization: Bearer <gateway-token>
Content-Type: application/json
```

Errors use:

```json
{"error":"human-readable message","code":"stable_machine_code"}
```

Unknown JSON fields are rejected. Request bodies are bounded. Timestamps are
UTC RFC 3339 with nanoseconds.

## Job schema

```json
{
  "id": "32 lowercase hexadecimal characters",
  "status": "queued",
  "prompt": "Inspect the repository and run tests.",
  "model": "",
  "sandbox": "workspace-write",
  "idempotency_key": "optional-client-key",
  "created_at": "2026-08-24T12:00:00Z",
  "started_at": null,
  "finished_at": null,
  "result": "",
  "error": "",
  "event_count": 0
}
```

Status values: `queued`, `running`, `succeeded`, `failed`, `canceled`.
Terminal states never transition again. The API never returns workspace paths
or credential locations.

## Endpoints

### `POST /v1/jobs`

Enqueue one Codex job. Returns `202 Accepted` and the job schema.

```json
{
  "prompt": "Inspect the repository and run tests.",
  "model": "optional-model-override",
  "sandbox": "workspace-write",
  "idempotency_key": "optional-client-key"
}
```

- `prompt`: required, nonblank, no larger than `PROMPT_MAX_BYTES`.
- `model`: optional; service default is used when empty.
- `sandbox`: optional; only `read-only` or `workspace-write`.
- `idempotency_key`: optional, 1-128 visible ASCII characters. The
  `Idempotency-Key` header is also accepted; supplying conflicting values is a
  `400`.
- A repeated key and identical request returns the original job with `200`.
- A repeated key and different request returns `409 idempotency_conflict`.
- A full queue returns `429 queue_full` with `Retry-After: 1`.

### `GET /v1/jobs/{id}`

Returns `200` with the job schema, or `404 job_not_found`.

### `DELETE /v1/jobs/{id}`

Requests cancellation. Returns `202` with the current job. Repeating a cancel
is idempotent. A completed job remains unchanged and is returned with `200`.

### `GET /v1/jobs/{id}/events?after={sequence}`

Returns `text/event-stream`. Existing events after the nonnegative `after`
sequence are replayed, then live events stream until the job is terminal or
the client disconnects.

```text
id: 1
event: codex
data: {"seq":1,"job_id":"...","type":"codex","at":"...","data":{}}
```

Delivery is at-least-once across reconnects. `seq` provides per-job ordering
and deduplication. Codex JSONL is embedded as the event `data`; invalid or
oversized lines become bounded diagnostic events rather than breaking the
stream.

### `GET /v1/capacity`

Returns a deterministic estimate from configured quota and measured averages.
Zero quota values mean unknown, not unlimited.

```json
{
  "worker_slots": 8,
  "worker_jobs_per_minute": 4,
  "rpm_jobs_per_minute": 10,
  "tpm_jobs_per_minute": 8,
  "effective_jobs_per_minute": 4,
  "bottleneck": "workers",
  "required_active_jobs_at_target": 12,
  "target_jobs_per_minute": 4
}
```

### `GET /metrics`

Prometheus text exposition for submitted, running, completed, failed,
canceled, rejected, queue depth, and worker capacity counters/gauges.

### `GET /healthz` and `GET /readyz`

`healthz` reports process liveness. `readyz` additionally verifies that the
data directory is writable and the Codex binary resolves. Both return minimal
JSON and `200` or `503`.

## Internal shared-queue boundary

`QUEUE_CONTRACT.md` defines proposed multi-replica lease, heartbeat, fencing,
retry, cancellation, and dead-letter behavior. T-010 is design-only and does
not add routes, fields, statuses, or error codes to this public v1 contract.
Any implementation-visible change requires additive API tests and a matching
contract update.

## Compatibility

This is the first contract. Additive fields are non-breaking. Removing or
renaming fields, statuses, routes, or event meanings requires a new API version.
