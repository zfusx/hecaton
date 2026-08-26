# Shared Queue Contract

## Status

| Field | Value |
| --- | --- |
| Contract status | accepted; Go boundary and local adapter implemented, shared backend pending |
| Related goal | G-002 |
| Related tasks | T-010 design, T-029 architecture freeze, T-030/T-031 implementation |
| Risk tier | P1 design; implementation becomes P1/P0 at dependency/schema/migration gates |
| Public API impact | none; existing v1 routes and wire schemas remain stable |
| Persistence selection | PostgreSQL is accepted for the first shared implementation |

This contract defines the behavior the shared queue/store must provide to
multiple API and worker replicas. PostgreSQL is the accepted first
authoritative backend. Acceptance does not add a dependency or schema and does
not authorize a migration, deployment, or public API change. T-030 completed
the backend-neutral Go boundary, Manager cutover, and local FileStore adapter
with fake-only tests. T-031 may add an opt-in driver and reversible schema
artifacts, but scheduled work may exercise them only against an
already-available disposable test database.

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

Each recovery batch samples backend time once, orders by expiry and job ID, and
locks at most its requested limit with `FOR UPDATE SKIP LOCKED`. Cancellation
takes precedence over retry. The current v1 retry is immediately eligible at
the sampled backend time, which is the zero-delay member of the bounded-backoff
policy. Recovery preserves generation and attempt, closes the exact attempt
audit with its final lease expiry, records `lease_expired`, clears ownership,
and moves exact locked counters in the same transaction. Exhaustion remains a
`retryable` attempt outcome whose attempt limit caused the dead letter;
cancel-requested expiry records a `canceled` outcome. An ambiguous batch commit
is acknowledged only when immutable evidence confirms every selected outcome.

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

## Accepted component boundary

The shared backend replaces both the in-process queue and the authoritative
FileStore job/event state. It is not an additional queue in front of FileStore.
Exactly one backend owns an acknowledged job for its entire lifetime.

The Go boundary is one `QueueStore` capability with these operations. Names are
frozen; concrete request and result structs are implemented by T-030.

| Operation | Required result |
| --- | --- |
| `Enqueue(ctx, request, admission)` | atomically return a new durable queued job, an identical existing job, `idempotency_conflict`, or `queue_full` |
| `Get(ctx, jobID)` | return the authoritative public job projection |
| `EventsAfter(ctx, jobID, sequence)` | return persisted events in ascending contiguous sequence |
| `Claim(ctx, owner, freeSlots, leaseDuration)` | return at most `freeSlots` jobs, each with its new immutable lease token |
| `Heartbeat(ctx, token, leaseDuration)` | return renewed token metadata, `cancel_requested`, `lease_lost`, or `terminal` |
| `AppendEvent(ctx, token, data)` | fence the caller, allocate the sequence, persist, and return the event atomically |
| `Complete(ctx, token, completion)` | fence the caller and atomically persist result, terminal event, job state, and lease release |
| `Fail(ctx, token, failure)` | fence the caller and atomically retry, cancel, or dead-letter according to policy |
| `Cancel(ctx, jobID)` | atomically cancel waiting work or mark a current lease for cancellation |
| `RecoverExpired(ctx, limit)` | reclaim a bounded set of expired leases using backend time and return their outcomes |
| `Stats(ctx)` | return authoritative waiting, leased, retry, and dead counts plus oldest available age |
| `Probe(ctx)` | verify connectivity and required schema compatibility without mutating business data |

All methods accept `context.Context`; no storage operation may outlive request
or worker shutdown indefinitely. A `LeaseToken` is an immutable value containing
`job_id`, `owner`, `generation`, and `expires_at`. Worker code must never
reconstruct or partially update a token.

Workspace allocation is deliberately outside `QueueStore`. A claimed attempt
gets a local disposable workspace keyed by job ID, attempt, and generation.
The database must never contain a host workspace path. Live in-process
notifications are also outside the correctness interface: a process may use
them as a latency optimization, while `EventsAfter` remains the durable SSE
replay path across replicas.

### Process roles

- API replicas validate requests, call `Enqueue`, `Get`, `Cancel`, and
  `EventsAfter`, and never claim work.
- Worker replicas claim only currently free local slots, create attempt-local
  workspaces, run the configured Codex runner, heartbeat independently of
  output, and use only fenced mutation operations.
- Every worker has a random process-instance owner ID. Restarting creates a new
  owner ID; owner IDs are never used as fencing generations.
- Expiry recovery is bounded and opportunistic on worker replicas. Correctness
  does not depend on a unique elected reaper.

The single-node backend remains supported through a local adapter implementing
the same Manager-facing boundary. FileStore remains the default after T-030 and
preserves its existing WAL, API behavior, and tests. It is never opened by more
than one process.

### T-030 implementation checkpoint

- Manager now sends enqueue, claim, heartbeat, event, completion, failure,
  cancellation, recovery, read, replay, stats, and probe operations through
  `QueueStore`. Its one-element in-process wake channel is only a latency hint;
  durable queue state determines which job may run.
- The compatibility constructor wraps FileStore in `LocalQueueStore`. A
  backend-neutral `NewQueueManager` accepts a separate `QueueStore` and
  workspace provider for T-031.
- Local admission uses short reservations and idempotency stripes. Per-job
  operation stripes keep unrelated FileStore creates, claims, events, and
  terminal commits concurrent while hiding the local snapshot/event
  intermediate state from external reads.
- Workers use a random process owner, generation-fenced tokens, a two-minute
  default lease, independent 30-second heartbeats, bounded opportunistic
  recovery, and workspaces keyed by job, attempt, and generation.
- Manager captures one maximum attempt for the local v1 path, preserving the
  existing behavior that a runner failure becomes terminal. Retry behavior is
  proven at the QueueStore layer but is not silently enabled as a public
  behavior change.
- Local attempt and generation metadata reset during restart recovery. The
  FileStore adapter retains the existing single-process crash boundary and is
  not evidence of distributed or cross-record database atomicity.

## Accepted PostgreSQL realization

PostgreSQL is the sole authoritative state system for the first multi-machine
backend. The logical schema will separate jobs, queue entries, events,
attempts, dead letters, and a queue admission counter. T-031 slice 1 defines
those records in reversible migration `0001_queue_store`. T-031 slice 2 embeds
that operator-reviewed pair for external migration tooling and adds a
driver-neutral, read-only `VerifySchema` probe; the driver, QueueStore, and
disposable execution proof remain pending. T-031 slice 3 adds the complete
read-only projection component for job lookup, event replay, queue statistics,
and probe delegation. T-031 slice 4 adds the complete atomic enqueue/admission
component. T-031 slice 5 adds the deterministic, generation-fenced claim
component. T-031 slice 6 adds the full-token, backend-clock heartbeat component.
T-031 slice 7 adds the fenced event-append component. T-031 slice 8 adds the
fenced terminal-success component. T-031 slice 9 adds fenced retry,
dead-letter, and worker-confirmed cancellation transitions. Queued/running
cancellation is added by T-031 slice 10. Slice 11 adds bounded, deterministic
expiry recovery. Slice 12 composes every reviewed component behind one
compile-time checked PostgreSQL `QueueStore`. D-008 freezes the driver and
runtime contract. T-031 slice 14 implements the dependency-free runtime-option
and credential-file validator behind that boundary. Dependency addition,
gateway opt-in wiring, and disposable execution proof remain pending.

Constructing the composite store is deliberately inert: it retains the supplied
`database/sql` handle but performs no query, connection attempt, schema probe,
repair, or migration. The process invokes `Probe` through its ordinary
readiness lifecycle before accepting traffic. Migrations remain explicit
operator actions and are never coupled to store construction.

### Driver and runtime configuration boundary

D-008 selects the stable v5 line of `github.com/jackc/pgx` with its `stdlib`
adapter. The exact reviewed release is pinned only when dependency addition is
authorized. Native pgx APIs are not mixed into queue operations: the single
`database/sql` handle remains the concurrent pool and transaction boundary
already exercised by the scripted tests.

`STORE_BACKEND=file` is the default and reads no PostgreSQL credential.
`STORE_BACKEND=postgres` is fail-closed and requires all of the following
before the HTTP listener or workers start:

| Setting | Contract |
| --- | --- |
| `POSTGRES_DSN_FILE` | absolute path to a bounded, owner-readable secret file containing one complete PostgreSQL URI; required and never logged |
| `POSTGRES_MAX_OPEN_CONNS` | required positive per-process budget; the operator proves the replica sum fits the database limit |
| `POSTGRES_MAX_IDLE_CONNS` | nonnegative and no greater than max open; defaults to the smaller of four or max open |
| `POSTGRES_CONN_MAX_IDLE_TIME` | positive idle release bound; default `5m` |
| `POSTGRES_CONN_MAX_LIFETIME` | positive connection rotation bound; default `30m` |
| `POSTGRES_CONNECT_TIMEOUT` | positive per-connection bound; default `5s` |
| `POSTGRES_PROBE_TIMEOUT` | positive startup/readiness bound; default `5s` |

The secret file is limited to 16 KiB, must not be a directory or group/world
readable, and may lose only one final LF or CRLF introduced by credential
projection. The remaining bytes are not trimmed or rewritten. The URI must use
`postgres` or `postgresql`, explicitly identify user, authentication material,
host, and database, and must not rely on a home-directory passfile. Plaintext
`POSTGRES_DSN` and nonempty pgx-recognized `PG*` connection variables are
configuration errors in PostgreSQL mode.

`internal/store/postgres.RuntimeOptions` and `LoadCredential` implement this
validation without importing a driver or opening a connection. The loader
rejects indirect and over-permissive files, bounds reads before parsing,
withholds the URI from exported formatting, emits only stable redacted errors,
requires one explicit `sslmode=verify-full`, and permits `sslmode=disable` only
when an internal disposable-proof flag and a loopback host agree. URI query
options cannot override identity, credential source, database endpoint, or the
runtime-owned connect timeout. This component remains unwired.

T-031 slice 15 adds the unwired `ParseRuntimeEnvironment` boundary. An absent
or explicit `file` backend returns immediately after inspecting only
`STORE_BACKEND`; it does not inspect a PostgreSQL path or setting. Explicit
`postgres` requires the DSN-file path and max-open budget, applies only the
defaults in the table above, parses overrides without echoing their values,
rejects ambient connection state before returning options, and runs the common
option validator. No environment setting can enable the disposable insecure
TLS flag. Parsing does not stat or read the credential, import a driver, open a
connection, run `Probe`, or make PostgreSQL selectable by the gateway.

The loader parses the URI without printing it, overrides the connection timeout
and `application_name=hecaton`, opens one bounded `sql.DB`, constructs the
Store, and runs `Probe` under `POSTGRES_PROBE_TIMEOUT`. A parse, TLS,
connection, schema, or probe failure closes the handle and emits only a stable
redacted classification. Driver/config objects and their errors must never
reach public responses, jobs, events, metrics, or ordinary logs because they
may retain secret-bearing connection material.

Non-disposable TCP deployments require certificate and hostname verification
equivalent to `sslmode=verify-full`. The explicitly disposable loopback proof
may use insecure transport. Startup never applies a migration, never falls back
to FileStore, and never starts workers or the listener before the selected
authority passes readiness. Shutdown stops admission, drains/stops Manager,
then closes the database handle.

The migration owns only schema `hecaton`. It creates `jobs`, `queue_entries`,
`attempts`, `events`, `dead_letters`, `queue_counters`, and
`schema_migrations`. Worker events and dead letters remain tied to a durable
attempt/generation. A control-plane terminal event created before the first
claim uses paired null attempt/generation audit; once an attempt exists, its
control-plane event references that durable attempt. Partial indexes support
eligible claims and expiry recovery, and checks constrain public and internal
state values. The reverse
migration drops only those named objects in dependency order and deliberately
does not use `CASCADE` or fail-open `IF EXISTS` clauses.

Migration artifacts are review inputs, not startup behavior. The service must
not apply them automatically. The probe pings the configured database, verifies
both required relations with `to_regclass`, requires latest migration identity
`queue_store` version 1, and checks that the initialized `default` queue counter
exists with nonnegative values. It performs no repair or mutation, preserves
context cancellation, and distinguishes typed `schema_incompatible` from
`backend_unavailable` outcomes. Operator-driven execution remains separate
work, and a reverse migration is destructive once jobs exist; real rollback
therefore follows the authority-preservation rules below rather than blindly
running the down file.

The PostgreSQL reader returns the existing public `domain.Job` projection,
normalizes database timestamps to UTC, maps absent jobs to `not_found`, and
fails closed on unknown states, negative counts, or broken terminal-time
invariants. Event replay first verifies the job, then returns committed JSONB
events in ascending sequence and rejects gaps, malformed JSON, or a log shorter
than the job's committed event count. Statistics use one backend-clock CTE and
the authoritative default counter row to report waiting, leased, retry, dead,
and oldest-due age without client-clock input. Every reader query is a
`SELECT`/`WITH`; it performs no lock-taking or mutation.

The PostgreSQL enqueuer begins one explicit `READ COMMITTED` transaction, locks
the `default` counter row while sampling `clock_timestamp()`, and resolves an
existing idempotency key before applying the waiting-capacity limit. A new job
uses that one backend time for its public creation time, queue eligibility, and
queue audit timestamps. Job insertion uses the partial unique idempotency
arbiter; queue-entry insertion and the locked-value-fenced counter increment
then commit in the same transaction. Any setup, scan, row-count, or partial
write failure rolls back. A commit error is never retried blindly: the
enqueuer reads the generated job ID and accepts success only when the stored
request hash confirms the original commit.

The PostgreSQL claimer begins one explicit `READ COMMITTED` transaction and
samples `clock_timestamp()` once in a materialized CTE. It selects at most the
caller's free slots, capped at 1,024 per internal call, from due `available` or
`retry_wait` rows ordered by `available_at`, `created_at`, and `job_id` with
`FOR UPDATE SKIP LOCKED`. The same transaction moves each selected row to
`leased`, increments attempt and generation exactly once, calculates expiry
from the sampled backend clock, changes the public job to `running`, records
the durable attempt audit, and atomically moves waiting/retry/leased counters.
Every row transition is fenced by the locked prior state, attempt, generation,
eligibility time, and absence of cancellation. Any partial failure rolls the
batch back. Claims become visible to Manager only after commit; an ambiguous
commit is accepted only when readback confirms every job ID, owner, generation,
expiry, and attempt in the returned batch.

The PostgreSQL heartbeater begins one explicit `READ COMMITTED` transaction and
samples `clock_timestamp()` exactly once. Renewal updates only a public
`running` job whose queue row is `leased`, uncanceled, unexpired at the sampled
backend time, and matches the complete prior job ID, owner, generation, and
expiry token. It replaces only the expiry and queue audit time; attempt and
generation never change. A zero-row conditional update is resolved under a row
lock to `cancel_requested`, `terminal`, or `lease_lost`, while corrupt
job/queue projections fail closed as `schema_incompatible`. A commit error is
accepted only when readback confirms the complete renewed token, leased/running
state, and no cancellation request; the renewal is never retried blindly.

The PostgreSQL event writer begins one explicit `READ COMMITTED` transaction,
locks both the queue entry and public job, and samples `clock_timestamp()` once.
It rejects a missing, stale, expired, canceled, terminal, or corrupt lease
before writing. The event insert and event-count update each repeat the full
job, running/leased state, owner, generation, prior-expiry, cancellation, and
backend-time fence. Sequence is allocated from the locked event count; event,
attempt/generation audit, and the new count commit atomically. A commit error is
accepted only when immutable event content, sequence, backend timestamp,
attempt, generation, attempt owner, and count readback prove that commit;
otherwise the result is `backend_unavailable` and the insert is not retried
blindly.

The PostgreSQL completer begins one explicit `READ COMMITTED` transaction,
locks the queue entry, job, and leased counter, and samples backend time once.
It accepts only the exact unexpired, uncanceled token and repeats that full
fence in one data-modifying CTE chain. The chain appends one `terminal` event,
finishes the attempt audit, publishes the succeeded job/result, moves the queue
entry to `done`, clears ownership, and decrements the exact prior leased count;
any missing link returns no row and rolls the entire transaction back. The
attempt audit records `final_lease_expires_at`, allowing an exact retry of the
token that committed to return the existing outcome while rejecting an older
pre-heartbeat token with the same owner and generation. Ambiguous commit
success requires readback of that final expiry plus terminal event, attempt,
generation, result, sequence, and backend timestamp; the mutation is never
blindly retried.

The PostgreSQL failer uses the same locked lease/job/counter order and one
backend clock for every failure class. Retryable work below `max_attempts`
closes the current attempt, records its final lease expiry and failure code,
projects the job back to `queued`, moves the queue entry to `retry_wait` at no
earlier than backend time, clears ownership, and atomically moves the exact
counter values from leased into waiting/retry. Permanent or exhausted work
instead appends one failed terminal event, closes the attempt, publishes the
failed job, moves the entry to `dead`, inserts the generation-linked dead
letter, and moves leased into dead. A worker-confirmed cancellation may consume
a cancellation-marked lease; it appends one canceled terminal event, closes
the attempt, publishes `canceled`/`done`, creates no dead letter, and decrements
leased. Exact terminal retries and ambiguous commits require complete queue,
attempt, event, final-expiry, failure-code, and dead-letter evidence. Retry
commit ambiguity additionally requires the exact scheduled availability,
message, audit time, and unchanged event count.

The PostgreSQL canceler locks the queue entry and public job with one backend
clock before classifying the request. A waiting `available` or `retry_wait`
job is canceled in one dependent transaction: append the next canceled
terminal event, publish the canceled job, move the entry to `done`, and move
the exact counter from waiting (and retry when applicable). A pre-claim event
uses paired null attempt/generation; a retry-wait event retains the last closed
attempt audit. A leased job keeps its owner, generation, expiry, public running
state, and counters; cancellation sets `cancel_requested_at` exactly once so
heartbeat/finalization remains worker-fenced. Repeated requests are idempotent,
terminal jobs return their immutable projection, and ambiguous commits require
exact request or terminal-event readback. Thus cancellation racing completion
is serialized by the same queue/job locks and never overwrites a terminal
winner.

### Transaction and locking rules

- Queue mutations use short `READ COMMITTED` transactions. No transaction or
  row lock remains open while Codex, a tool, a heartbeat wait, or network I/O
  outside PostgreSQL runs.
- Each operation samples `clock_timestamp()` once inside PostgreSQL and reuses
  that value as `backend_now`. Client clocks do not determine eligibility,
  expiry, retry, or audit timestamps.
- Claim selects deterministically ordered eligible rows with
  `FOR UPDATE SKIP LOCKED`, limited to the caller's free slots, then updates and
  returns the claims in the same transaction.
- One queue-counter row is locked during enqueue to enforce the global waiting
  capacity exactly. Claim, queued cancellation, retry, and terminal transitions
  adjust the corresponding counters in their business transaction. Counter
  reconciliation from authoritative rows is an operator repair, never normal
  admission logic.
- A unique idempotency constraint preserves the current global v1 key scope.
  Enqueue resolves concurrent inserts atomically and compares the stored
  request hash before returning an existing job. Tenant-scoped keys require a
  later public contract change.
- Events have a unique `(job_id, sequence)` constraint. Sequence allocation,
  lease validation, event insertion, and the job event-count projection share
  one transaction.
- Every worker write predicates on `job_id`, `lease_owner`,
  `lease_generation`, `queue_state='leased'`, and an unexpired lease. Zero
  affected rows is resolved to `cancel_requested`, `terminal`, or
  `lease_lost`; it is never treated as success.
- Completion and retry/dead-letter paths lock the queue row, validate the full
  token, append at most one terminal event, update the public projection,
  adjust counters, and release ownership in one commit.
- Recovery claims expired rows in bounded batches with `SKIP LOCKED`; a new
  claim, not recovery itself, increments the generation. A stale worker can
  continue local computation but cannot commit it.

`LISTEN`/`NOTIFY` may wake claimers or SSE readers after commit, but notifications
are hints only. Polling with bounded exponential backoff and jitter is required
for liveness because notifications are not the durable queue or event log.

### Error and retry contract

The storage layer returns stable typed outcomes: `queue_full`,
`idempotency_conflict`, `not_found`, `lease_lost`, `cancel_requested`,
`terminal`, `schema_incompatible`, and `backend_unavailable`. Manager maps only
the existing public outcomes to v1 errors. Lease loss stops the local sandbox
and is not itself a new terminal job result. Ambiguous commit outcomes are read
back by job ID and token before any retry.

Database deadlocks, serialization failures, and transient connection failures
may retry only the bounded database transaction. They must never rerun a Codex
attempt implicitly. Retry loops use capped jitter and respect context
cancellation.

## Compatibility and rollout

- `POST /v1/jobs`, job JSON, cancellation behavior, SSE event envelopes, and
  existing error codes remained unchanged through T-030 and must remain so in
  T-031.
- Additive internal attempt/generation fields are not returned by v1. Additive
  metrics may expose distributed queue health without changing existing names.
- `STORE_BACKEND=file` remains the default. `STORE_BACKEND=postgres` is opt-in
  only after schema compatibility and readiness checks pass. Configuration
  must reject unknown backends and missing PostgreSQL settings.
- File and PostgreSQL stores are separate authorities. There is no dual-write,
  automatic fallback, or automatic data migration. A process fails readiness
  rather than silently switching stores.
- The first PostgreSQL proof uses empty disposable state, fake Codex, at least
  two API replicas and two worker replicas, and no external tenant traffic.
- Before any future real cutover, stop admission, drain or explicitly account
  for every nonterminal file-backed job, back up both authorities, verify the
  target schema and counts, then switch all replicas together. That procedure
  requires a separate P0 approval.
- Rollback stops PostgreSQL writers and preserves the database. Returning to
  FileStore is safe only when PostgreSQL acknowledged no jobs, or after a
  separately reviewed export/import proves complete jobs, events, idempotency,
  and terminal-state equivalence. Otherwise roll forward with the last
  PostgreSQL-compatible binary.
- Schema changes are expand/contract: add compatible structures first, deploy
  compatible readers/writers, backfill under a bounded operator plan, and drop
  old structures only in a later approved release. Every migration artifact
  needs a reverse or documented forward-only recovery path before review.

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

Decision: PostgreSQL is accepted as the first authoritative shared queue/store.
The driver, schema, migration execution, credentials, and deployment remain
separate gated work.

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

T-030 fake-clock and fake-Codex tests cover the local boundary, including
claim, heartbeat, cancellation, retry, expiry/reclaim, terminal idempotency,
attempt-scoped workspaces, contiguous events, and stale-generation rejection.
They do not satisfy the multi-replica PostgreSQL proof below.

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

The PostgreSQL acceptance harness additionally starts at least two independent
API instances and two worker instances against one disposable database,
records every accepted submission independently, and reconciles jobs, attempts,
events, counters, and dead letters after each fault. Fake workers expose gates
for pause, crash, delayed completion, duplicate completion, heartbeat loss, and
stale event emission. Zero lost acknowledged jobs, duplicate current leases,
accepted stale writes, event gaps, duplicate terminal events, or capacity
oversubscription are permitted.

Fault injection must cover process kill, paused worker, lost heartbeat response,
backend failover, delayed completion, duplicate delivery, and network partition.

### T-031 disposable acceptance checkpoint

On 2026-08-26, the opt-in implementation passed its bounded phase gate against
PostgreSQL 17.11 in a disposable Docker container. The migration completed an
operator-driven `up -> down -> up` cycle. Two independent connection pools
proved exact global admission (10 accepted and 22 rejected from 32 concurrent
submissions), disjoint claims, heartbeat and generation fencing, retry,
dead-letter, expiry recovery, and contiguous event order with real PostgreSQL
transactions. Separately, two HTTP/Manager/worker replicas completed 20 jobs
through the unchanged `/v1/jobs` lifecycle using gated fake Codex executables;
both workers executed work and every job was readable from the opposite API.
The HTTP proof passed ten race-detector repetitions.

This checkpoint completes T-031 and permits T-032 to start. It does not issue
the full distributed reliability certificate described above: process-kill,
database restart/failover, network-partition, duplicate-delivery, and prolonged
soak fault evidence remain outstanding, and no persistent database migration or
deployment was authorized.

## Sources

Accessed 2026-08-24 and revalidated 2026-08-25:

- [PostgreSQL `SELECT`, including `SKIP LOCKED`](https://www.postgresql.org/docs/current/sql-select.html)
- [PostgreSQL `INSERT`, including atomic `ON CONFLICT`](https://www.postgresql.org/docs/current/sql-insert.html)
- [PostgreSQL date/time functions and backend clock semantics](https://www.postgresql.org/docs/current/functions-datetime.html)
- [Redis `XREADGROUP`](https://redis.io/docs/latest/commands/xreadgroup/)
- [Redis `XAUTOCLAIM`](https://redis.io/docs/latest/commands/xautoclaim/)
- [NATS JetStream acknowledgements and redelivery](https://docs.nats.io/learn/jetstream/acknowledgment)
- [NATS JetStream retention policies](https://docs.nats.io/learn/jetstream/retention-policies)
- [NATS JetStream node-loss behavior](https://docs.nats.io/learn/jetstream/surviving-node-loss)
