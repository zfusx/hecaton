# Shared Queue Contract

## Status

| Field | Value |
| --- | --- |
| Contract status | proposed internal v2; design only |
| Related goal | G-002 |
| Related task | T-010 |
| Risk tier | P1 design; implementation becomes P1/P0 at dependency/schema/migration gates |
| Public API impact | none in this task |
| Persistence selection | not approved |

This contract defines the behavior a future shared queue/store must provide to
multiple API and worker replicas. It does not authorize a dependency, schema,
migration, deployment, or public API change.

## Guarantees and limits

| Property | Contract |
| --- | --- |
| enqueue durability | acknowledge submission only after the job and queue record are durable |
| delivery | at least once; duplicate attempts are possible after failure or partition |
| ownership | at most one current lease token for a job at a time |
| stale-worker safety | every mutating worker operation is fenced by owner plus generation |
| ordering | eligible work is claimed by `available_at`, `created_at`, then `job_id` |
| terminal state | terminal jobs never transition or acquire another lease |
| event ordering | one monotonically increasing sequence per job |
| clock | lease and retry timestamps use the shared backend's clock |
| exactly once | not claimed; external tool side effects cannot be rolled back |

A lease prevents two workers from both being authoritative. It cannot prevent a
partitioned or paused process from continuing local computation. A worker that
loses its lease must terminate its sandbox and is forbidden from committing
events, results, acknowledgements, or terminal state.

## Logical records

### Queue record

Each job has exactly one logical queue record:

| Field | Meaning |
| --- | --- |
| `job_id` | immutable job identifier and unique key |
| `queue_state` | `available`, `leased`, `retry_wait`, `done`, or `dead` |
| `available_at` | backend time at which the job may next be claimed |
| `attempt` | successful claim count, incremented atomically on every claim |
| `max_attempts` | immutable positive attempt limit captured at enqueue |
| `lease_owner` | opaque worker-instance identifier while leased |
| `lease_generation` | monotonically increasing 64-bit fencing token |
| `lease_expires_at` | backend timestamp after which the lease is invalid |
| `cancel_requested_at` | backend timestamp when cancellation was requested |
| `last_failure_code` | bounded, stable internal failure classification |
| `created_at`, `updated_at` | backend timestamps for ordering and audit |

The internal queue state does not add public API statuses. Its projection is:

| Internal state | Existing public status |
| --- | --- |
| first-attempt `available` or `retry_wait` | `queued` |
| `leased` | `running` |
| `done` | `succeeded` or `canceled` |
| `dead` | `failed` |

Retrying a failed attempt may therefore move `running` back to `queued`, as the
current single-node restart recovery already does. Terminal status remains
immutable.

### Lease token

Workers receive and must present the full token on every mutation:

```text
(job_id, lease_owner, lease_generation, lease_expires_at)
```

The generation increments on every new claim or reclaim and never resets.
Owner identity alone is not a fencing token because a restarted worker may
reuse an identity. A matching token is valid only while the job is `leased`,
nonterminal, not canceled, and unexpired according to backend time.

### Dead-letter record

Dead-lettering is a durable state transition, not a log line. The record keeps
the job identifier, final generation, attempts, bounded failure code/message,
failure class, and backend timestamp. It references the authoritative job
request rather than copying credentials or workspace contents.

## Operations

Implementations may expose different language APIs, but must preserve these
atomic behaviors.

### Enqueue

1. Validate the request and idempotency tuple.
2. In one atomic commit, create the job and queue record or return the existing
   identical job.
3. Enforce global waiting-queue admission across all API replicas in that same
   commit. Recovery and retry are never discarded merely because admission is
   full.
4. Set `queue_state=available`, `available_at=backend_now`, `attempt=0`, and a
   positive immutable `max_attempts`.

Conflicting use of an idempotency key remains a conflict. A response is not sent
until durability is confirmed.

### Claim

1. Select at most the caller's free worker slots. Do not prefetch long-running
   Codex jobs into leases that cannot start immediately.
2. Eligible records are nonterminal `available` or due `retry_wait` records
   whose `available_at <= backend_now`.
3. Lock/compare-and-swap the selected records without waiting behind other
   claimers, using the deterministic ordering defined above.
4. Atomically increment `attempt` and `lease_generation`, set the owner and
   `lease_expires_at=backend_now+lease_duration`, and move to `leased`/`running`.
5. Return the new lease token only after the claim commit succeeds.

Initial evaluation values are a 120-second lease and a 30-second heartbeat.
The invariant is `lease_duration >= 3 * heartbeat_interval`; exact production
values require failure-injection results.

### Heartbeat

- Extend the lease to `backend_now+lease_duration` only when owner, generation,
  state, cancellation flag, and unexpired lease all match.
- Return a distinct `lease_lost`, `cancel_requested`, or `terminal` result when
  the conditional mutation affects no current lease.
- A heartbeat never changes the generation or attempt.
- The worker starts shutting down its sandbox if it cannot confirm renewal
  before the expiry minus a safety margin. It must stop no later than expiry.

Heartbeat work runs independently from Codex output so a quiet or blocked child
process does not accidentally lose ownership.

### Append event

- Validate the current lease token and allocate the next per-job sequence in one
  atomic commit.
- Reject stale generations without publishing the event to live subscribers.
- Tag the stored event internally with its attempt and generation for audit.
- Preserve at-least-once SSE replay by sequence; wire-format changes require a
  separate additive API contract change.

### Complete

In one atomic commit, conditional on the current lease token:

1. write the bounded result and terminal job status;
2. append the terminal event with the next sequence;
3. set `queue_state=done` and clear lease fields.

A stale completion returns `lease_lost` and changes nothing. Repeating a
completion with the same token returns the already committed terminal outcome;
it does not append a second terminal event.

### Fail and retry

Failures are classified as `retryable`, `permanent`, or `canceled`.

- `retryable` with attempts remaining: atomically set `retry_wait`, clear lease
  ownership, calculate a bounded backoff from backend time, and project the job
  back to `queued`.
- `permanent`, or `attempt >= max_attempts`: atomically set the job to `failed`,
  set `queue_state=dead`, append one terminal event, and create the dead-letter
  record.
- `canceled`: atomically set `canceled`, `done`, append the terminal event, and
  clear the lease.

The first implementation proposal is three attempts with retry delays of 5 and
30 seconds plus jitter. These are evaluation inputs, not authorized production
configuration.

### Cancel

- For `available` or `retry_wait`, cancellation atomically reaches
  `canceled`/`done` and removes the job from eligibility.
- For `leased`, record `cancel_requested_at`. Heartbeat observes it, stops the
  sandbox, and completes cancellation with the current token.
- If the worker disappears, expiry recovery converts a cancel-requested lease
  directly to `canceled` rather than retrying it.
- Cancellation racing completion has exactly one committed terminal result;
  the loser reads that result and does not overwrite it.

### Expiry recovery

Workers perform bounded opportunistic recovery, so liveness does not depend on
one elected reaper.

- An expired, cancel-requested lease becomes `canceled`/`done`.
- An expired lease with attempts remaining becomes `retry_wait` with bounded
  backoff and cleared ownership.
- An expired lease at the limit becomes `failed`/`dead` with a dead-letter
  record.
- The next claim increments the generation, fencing the expired worker.

### Dead-letter replay

Terminal jobs are immutable. An operator-approved replay creates a new job ID
and a new queue record linked to the dead job; it never resets the dead record.
The replay request is revalidated and uses a fresh idempotency scope. A public
operator endpoint is out of scope for this contract.

## Consistency boundaries

The following changes must share one transaction or equivalent atomic boundary:

- idempotency decision, job creation, queue admission, and enqueue;
- claim state, attempt, generation, owner, and expiry;
- event sequence allocation and event append;
- completion status, terminal event, and lease release;
- retry/dead decision, job projection, lease release, and dead-letter creation;
- queued cancellation and terminal event.

Message acknowledgment by itself is not a business commit. If the queue broker
and job database are different systems, the adapter must add a transactional
outbox/inbox and the same fencing rules; broker delivery ownership is not enough.

## Backpressure and fairness

- `QUEUE_CAPACITY` becomes a shared admission limit, not a per-process channel
  size. Waiting depth counts `available` and `retry_wait`; leased jobs consume
  worker slots instead.
- Recovery may temporarily push waiting depth over the admission limit. New
  submissions are rejected until it falls below the limit.
- Claim order is deterministic FIFO by due time and creation order. A future
  priority or tenant-fair scheduler requires a separate contract change.
- Each worker claims only its locally free slots and uses bounded polling with
  jitter to avoid a thundering herd.

## Observability

Required metrics are claim latency, waiting depth, oldest available age,
current leases, heartbeat failures, expired leases, reclaimed jobs, attempts,
retry delay, dead-letter count, stale-token rejections, and cancellation
latency. Logs include job ID, worker ID, attempt, and generation, but never
prompt text, credentials, result contents, or workspace paths.

Alerts must cover an increasing oldest-available age, repeated lease loss, any
dead-letter growth, recovery backlog, and a sustained stale-token rejection
rate.

## Backend comparison

| Criterion | PostgreSQL | Redis Streams | NATS JetStream |
| --- | --- | --- | --- |
| native work claiming | row lock plus `SKIP LOCKED` | consumer groups and pending-entry list | durable pull consumer |
| stale recovery | conditional timestamp update | `XAUTOCLAIM` by idle time | `AckWait` redelivery and in-progress ack |
| fencing generation | natural conditional row update | application record/script required | external authoritative record required |
| job/event/lease atomicity | one database transaction | possible only if all state shares Redis; not atomic with SQL | ack is separate from business-state commit |
| retry limit | application transaction | delivery count plus application policy | `MaxDeliver` and backoff |
| dead letter | ordinary durable table/transaction | application stream and transfer logic | no built-in DLQ; advisory-driven application flow |
| operational shape | one authoritative state system | fast broker, often plus a database | strong messaging layer, often plus a database |
| fit for first shared implementation | best fit to evaluate | secondary choice when Redis is already operated | later transport option when broker scale is justified |

### PostgreSQL

PostgreSQL documents `SKIP LOCKED` specifically as useful for avoiding lock
contention among multiple consumers of a queue-like table. It can commit the
claim, fencing generation, state transition, idempotency record, events, and
dead letter under one transaction model. The costs are polling, connection-pool
discipline, hot-row/index design, and table maintenance.

Recommendation: evaluate PostgreSQL first as the authoritative shared
queue/store. This is a recommendation only; adding the driver, schema, or
migration requires owner approval and a separate task.

### Redis Streams

Consumer groups track delivered-but-unacknowledged entries in a pending list.
`XAUTOCLAIM` transfers sufficiently idle entries, resets idle time, and exposes
delivery counts. This maps well to redelivery, but it only reduces duplicate
processing and does not fence an old Codex worker from later state writes.
Trimming can also remove an entry that is still represented in the pending
list, which recovery code must detect.

Redis is a viable choice when it is already an approved durable service and the
authoritative job state also lives there. Pairing it with another database
otherwise introduces an outbox/inbox and two-system recovery problem.

### NATS JetStream

JetStream durable pull consumers support explicit ack, in-progress renewal,
`AckWait`, delayed negative ack, backoff, and `MaxDeliver`. File-backed R=3
streams and replicated consumers provide a strong HA message layer. However,
JetStream explicitly has no built-in dead-letter queue when `MaxDeliver` is
exceeded; an advisory must drive custom handling. Broker acknowledgment also
cannot atomically commit this gateway's job status and event sequence.

JetStream is attractive when the platform already needs NATS fan-out or very
high broker throughput. It is not the simplest first authoritative store for
the current API semantics.

## Required implementation tests

Before any backend can satisfy this contract, deterministic integration tests
must prove:

1. concurrent replicas never receive two current tokens for one job;
2. stale heartbeat, event append, completion, failure, and ack are rejected;
3. worker death is reclaimed after expiry and never before expiry;
4. cancellation versus completion produces exactly one terminal state/event;
5. retry exhaustion produces one durable dead-letter record;
6. idempotent submissions across API replicas create one job;
7. event sequences stay contiguous across retries and failover;
8. backend-clock semantics tolerate client clock skew;
9. storage restart/failover preserves acknowledged enqueue and terminal commits;
10. admission capacity is enforced globally under concurrent submitters.

Fault injection must cover process kill, paused worker, lost heartbeat response,
backend failover, delayed completion, duplicate delivery, and network partition.

## Sources

Accessed 2026-08-24:

- [PostgreSQL `SELECT`, including `SKIP LOCKED`](https://www.postgresql.org/docs/current/sql-select.html)
- [Redis `XREADGROUP`](https://redis.io/docs/latest/commands/xreadgroup/)
- [Redis `XAUTOCLAIM`](https://redis.io/docs/latest/commands/xautoclaim/)
- [NATS JetStream acknowledgements and redelivery](https://docs.nats.io/learn/jetstream/acknowledgment)
- [NATS JetStream retention policies](https://docs.nats.io/learn/jetstream/retention-policies)
- [NATS JetStream node-loss behavior](https://docs.nats.io/learn/jetstream/surviving-node-loss)
