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

`POST /v1/responses` is the one exception to the legacy error envelope: it
uses the nested OpenAI-style error object documented with that endpoint. The
existing `/v1/jobs` routes and their error bodies do not change.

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

### `POST /v1/responses`

Create one text-only response through the same durable job lifecycle as
`POST /v1/jobs`. This is a deliberately limited OpenAI-compatible façade, not
a claim of complete Responses API compatibility.

```json
{
  "model": "gpt-5.6-luna",
  "input": "Inspect the repository and summarize the failing tests.",
  "stream": false
}
```

- `model` is required and must satisfy the existing job model validation.
- `input` is required and must be a nonblank JSON string within
  `PROMPT_MAX_BYTES`. Message arrays, content arrays, images, files, and audio
  are not accepted.
- `stream` is an optional JSON boolean and defaults to `false`.
- `Idempotency-Key` is accepted as a header and has the same replay/conflict
  semantics as `POST /v1/jobs`.
- No request bypasses `Manager` or the configured `QueueStore`. The façade uses
  the fixed `workspace-write` sandbox and persists the same job, events, and
  terminal projection as the native API.
- All other request fields are rejected with `400 unsupported_parameter` and
  name the field in `error.param`. In particular, `instructions`, `tools`,
  `tool_choice`, `background`, `conversation`, `previous_response_id`,
  `include`, `metadata`, `reasoning`, `text`, `temperature`, `top_p`,
  `max_output_tokens`, `store`, `user`, and cache controls are unsupported.
- A full queue returns `429 queue_full` with `Retry-After: 1`. Authentication,
  validation, conflict, capacity, and internal failures use the OpenAI-style
  error body below; native endpoint errors remain unchanged.

The non-streaming form waits for the durable job to become terminal and
returns `200` with an OpenAI-shaped response. `id` is `resp_` plus the Hecaton
job ID, output message IDs use `msg_` plus that job ID, `created_at` and
`completed_at` are Unix seconds, and the model is the requested model. A
successful response has one assistant `message` with one `output_text` part.
Usage is `null` because the gateway does not yet persist authoritative token
usage. Failed and canceled jobs return terminal response objects with status
`failed` or `cancelled`; they are not rewritten as successful output.

```json
{
  "id": "resp_0123456789abcdef0123456789abcdef",
  "object": "response",
  "created_at": 1787673600,
  "completed_at": 1787673601,
  "status": "completed",
  "error": null,
  "incomplete_details": null,
  "instructions": null,
  "max_output_tokens": null,
  "model": "gpt-5.6-luna",
  "output": [{
    "id": "msg_0123456789abcdef0123456789abcdef",
    "type": "message",
    "status": "completed",
    "role": "assistant",
    "content": [{"type":"output_text","text":"Done.","annotations":[]}]
  }],
  "parallel_tool_calls": false,
  "previous_response_id": null,
  "reasoning": {"effort":null,"summary":null},
  "store": true,
  "temperature": 1,
  "text": {"format":{"type":"text"}},
  "tool_choice": "none",
  "tools": [],
  "top_p": 1,
  "truncation": "disabled",
  "usage": null,
  "user": null,
  "metadata": {}
}
```

With `stream:true`, the response is `text/event-stream`. Events use the
official typed `event:` names and carry a JSON `type` plus a monotonically
increasing `sequence_number`. A successful stream emits
`response.created`, an observed `response.in_progress` when applicable, then
`response.output_item.added`, `response.content_part.added`, exactly one
`response.output_text.delta` containing the persisted final result,
`response.output_text.done`, `response.content_part.done`,
`response.output_item.done`, and `response.completed`. The façade never
converts Codex progress JSONL into invented model-token deltas. Terminal
failure and cancellation emit `response.failed` with the truthful terminal
response object and no output events. Streams are not resumable through this
façade; durable replay remains available from `/v1/jobs/{id}/events` using the
job ID embedded in the response ID.

Responses façade errors use:

```json
{
  "error": {
    "message": "Unsupported parameter: 'tools'.",
    "type": "invalid_request_error",
    "param": "tools",
    "code": "unsupported_parameter"
  }
}
```

#### Opt-in hybrid execution

`RESPONSES_MODE=durable` remains the default behavior documented above.
`RESPONSES_MODE=hybrid` is an additive operator opt-in defined completely in
`RESPONSES_FAST_LANE_CONTRACT.md`.

In hybrid mode, a valid request without `Idempotency-Key` uses the direct
OpenAI Responses lane. It does not create a Hecaton job or support native job
status, replay, or cancellation. The upstream response shape, usage, model,
response ID, errors, and typed streaming events are passed through within
strict size and header bounds. Hecaton adds
`X-Hecaton-Execution-Lane: direct`.

A valid request with `Idempotency-Key` continues through Manager and the
configured QueueStore, preserving the complete durable behavior above, and
adds `X-Hecaton-Execution-Lane: durable`. Native `POST /v1/jobs` is always
durable. There is no automatic direct-to-durable or durable-to-direct retry.

The direct lane uses nonblocking admission. When all direct slots are active,
it immediately returns `429 fast_lane_full` with `Retry-After: 1`; it never
places the request in the durable queue. Direct client disconnect propagates
transport cancellation but is not a guarantee that the upstream provider
stopped generation or billing.

Hybrid mode preserves the same limited request fields. Tools, workspace
execution, background responses, continuation, custom storage, and all other
unsupported fields still fail closed before routing. Operators needing Codex,
durability, or replay use `/v1/jobs`, `Idempotency-Key`, or durable mode.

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

`QUEUE_CONTRACT.md` defines the accepted multi-replica lease, heartbeat,
fencing, retry, cancellation, and dead-letter behavior, with PostgreSQL as the
first shared backend. T-029 freezes only the internal architecture: it does not
add routes, fields, statuses, or error codes to this public v1 contract.

T-030 moved Manager behind the lease-aware boundary without changing any route,
status, error code, JSON field, or SSE envelope. Attempt, lease, generation,
retry, and dead-letter fields remain internal. T-031 must preserve those wire
formats while adding an opt-in shared backend. A backend failure must fail
readiness or return the existing bounded internal error; it must not silently
switch authorities. Any implementation-visible or additive metric change
requires tests and a matching contract update.

T-034 freezes a future opt-in direct lane as a deliberate exception to the
Manager/QueueStore lifecycle. That exception exists only in hybrid Responses
mode and only for answer-only requests without `Idempotency-Key`. Durable mode,
the jobs API, and the Codex runner contract remain unchanged. T-035 implements
the internal bounded JSON/SSE upstream capability. T-036 implements exact
opt-in configuration, projected-credential startup, direct JSON/SSE routing,
durable idempotency selection, classified errors, lane headers, and shutdown
closure. Durable remains the default. The hybrid path has passed the T-037
portable 200-client harness and the T-038 reproducible 4-vCPU/8-GB Docker
resource certificate; these prove local connection capacity, not OpenAI quota.

## Compatibility

This is the first contract. Additive fields are non-breaking. Removing or
renaming fields, statuses, routes, or event meanings requires a new API version.
