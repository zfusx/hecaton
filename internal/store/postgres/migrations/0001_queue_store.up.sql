BEGIN;

CREATE SCHEMA hecaton;

CREATE TABLE hecaton.schema_migrations (
    version bigint PRIMARY KEY,
    name text NOT NULL,
    applied_at timestamptz NOT NULL
);

CREATE TABLE hecaton.jobs (
    job_id text PRIMARY KEY CHECK (job_id ~ '^[0-9a-f]{32}$'),
    status text NOT NULL CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'canceled')),
    prompt text NOT NULL,
    model text NOT NULL,
    sandbox text NOT NULL CHECK (sandbox IN ('read-only', 'workspace-write')),
    idempotency_key text,
    request_hash text NOT NULL,
    created_at timestamptz NOT NULL,
    started_at timestamptz,
    finished_at timestamptz,
    result text NOT NULL DEFAULT '',
    error text NOT NULL DEFAULT '',
    event_count bigint NOT NULL DEFAULT 0 CHECK (event_count >= 0),
    CHECK ((status IN ('succeeded', 'failed', 'canceled')) = (finished_at IS NOT NULL))
);

CREATE UNIQUE INDEX jobs_idempotency_key_unique
    ON hecaton.jobs (idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE TABLE hecaton.queue_counters (
    queue_name text PRIMARY KEY,
    waiting bigint NOT NULL CHECK (waiting >= 0),
    leased bigint NOT NULL CHECK (leased >= 0),
    retry_wait bigint NOT NULL CHECK (retry_wait >= 0),
    dead bigint NOT NULL CHECK (dead >= 0),
    updated_at timestamptz NOT NULL
);

CREATE TABLE hecaton.queue_entries (
    job_id text PRIMARY KEY REFERENCES hecaton.jobs (job_id) ON DELETE RESTRICT,
    queue_state text NOT NULL CHECK (queue_state IN ('available', 'leased', 'retry_wait', 'done', 'dead')),
    available_at timestamptz NOT NULL,
    attempt integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    max_attempts integer NOT NULL CHECK (max_attempts > 0),
    lease_owner text,
    lease_generation bigint NOT NULL DEFAULT 0 CHECK (lease_generation >= 0),
    lease_expires_at timestamptz,
    cancel_requested_at timestamptz,
    last_failure_code text NOT NULL DEFAULT '' CHECK (octet_length(last_failure_code) <= 128),
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    CHECK (
        (queue_state = 'leased' AND lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL)
        OR
        (queue_state <> 'leased' AND lease_owner IS NULL AND lease_expires_at IS NULL)
    )
);

CREATE INDEX queue_entries_claim_idx
    ON hecaton.queue_entries (available_at, created_at, job_id)
    WHERE queue_state IN ('available', 'retry_wait');

CREATE INDEX queue_entries_expiry_idx
    ON hecaton.queue_entries (lease_expires_at, job_id)
    WHERE queue_state = 'leased';

CREATE INDEX queue_entries_cancel_idx
    ON hecaton.queue_entries (cancel_requested_at, job_id)
    WHERE cancel_requested_at IS NOT NULL;

CREATE TABLE hecaton.attempts (
    job_id text NOT NULL REFERENCES hecaton.jobs (job_id) ON DELETE RESTRICT,
    attempt integer NOT NULL CHECK (attempt > 0),
    lease_generation bigint NOT NULL CHECK (lease_generation > 0),
    lease_owner text NOT NULL,
    claimed_at timestamptz NOT NULL,
    initial_lease_expires_at timestamptz NOT NULL,
    final_lease_expires_at timestamptz,
    finished_at timestamptz,
    outcome text CHECK (outcome IN ('succeeded', 'retryable', 'permanent', 'canceled', 'expired')),
    failure_code text NOT NULL DEFAULT '' CHECK (octet_length(failure_code) <= 128),
    PRIMARY KEY (job_id, attempt),
    UNIQUE (job_id, lease_generation),
    CHECK ((finished_at IS NULL) = (outcome IS NULL)),
    CHECK ((finished_at IS NULL) = (final_lease_expires_at IS NULL))
);

CREATE TABLE hecaton.events (
    job_id text NOT NULL REFERENCES hecaton.jobs (job_id) ON DELETE RESTRICT,
    sequence bigint NOT NULL CHECK (sequence > 0),
    event_type text NOT NULL CHECK (octet_length(event_type) BETWEEN 1 AND 64),
    event_data jsonb NOT NULL,
    attempt integer CHECK (attempt > 0),
    lease_generation bigint CHECK (lease_generation > 0),
    created_at timestamptz NOT NULL,
    PRIMARY KEY (job_id, sequence),
    CHECK ((attempt IS NULL) = (lease_generation IS NULL)),
    FOREIGN KEY (job_id, attempt) REFERENCES hecaton.attempts (job_id, attempt) ON DELETE RESTRICT,
    FOREIGN KEY (job_id, lease_generation) REFERENCES hecaton.attempts (job_id, lease_generation) ON DELETE RESTRICT
);

CREATE TABLE hecaton.dead_letters (
    job_id text PRIMARY KEY REFERENCES hecaton.jobs (job_id) ON DELETE RESTRICT,
    final_generation bigint NOT NULL CHECK (final_generation > 0),
    attempts integer NOT NULL CHECK (attempts > 0),
    failure_class text NOT NULL CHECK (failure_class IN ('retryable', 'permanent')),
    failure_code text NOT NULL CHECK (octet_length(failure_code) BETWEEN 1 AND 128),
    failure_message text NOT NULL CHECK (octet_length(failure_message) <= 1024),
    dead_at timestamptz NOT NULL,
    FOREIGN KEY (job_id, attempts) REFERENCES hecaton.attempts (job_id, attempt) ON DELETE RESTRICT,
    FOREIGN KEY (job_id, final_generation) REFERENCES hecaton.attempts (job_id, lease_generation) ON DELETE RESTRICT
);

INSERT INTO hecaton.queue_counters (
    queue_name, waiting, leased, retry_wait, dead, updated_at
) VALUES (
    'default', 0, 0, 0, 0, clock_timestamp()
);

INSERT INTO hecaton.schema_migrations (version, name, applied_at)
VALUES (1, 'queue_store', clock_timestamp());

COMMIT;
