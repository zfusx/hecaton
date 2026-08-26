package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/zfusx/hecaton/internal/domain"
	queue "github.com/zfusx/hecaton/internal/store"
)

const succeededTerminalData = `{"status":"succeeded"}`

// Completer owns the fenced PostgreSQL terminal-success transaction. The
// caller's lease must still be current when every durable effect is applied.
type Completer struct {
	db *sql.DB
}

func NewCompleter(db *sql.DB) (*Completer, error) {
	if db == nil {
		return nil, errors.New("postgres completer requires a database handle")
	}
	return &Completer{db: db}, nil
}

func (completer *Completer) Complete(ctx context.Context, token queue.LeaseToken, completion queue.Completion) (domain.Job, error) {
	if token.JobID == "" || strings.TrimSpace(token.Owner) == "" || token.Generation == 0 || token.Generation > math.MaxInt64 || token.ExpiresAt.IsZero() {
		return domain.Job{}, errors.New("complete requires a complete supported lease token")
	}
	if !utf8.ValidString(completion.Result) {
		return domain.Job{}, errors.New("completion result must be valid UTF-8")
	}
	if err := ctx.Err(); err != nil {
		return domain.Job{}, err
	}

	tx, err := completer.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return domain.Job{}, classifyDatabaseError(ctx, "begin completion", err)
	}
	defer func() { _ = tx.Rollback() }()

	projection, err := scanCompletionProjection(ctx, tx.QueryRowContext(ctx, `
WITH operation_clock AS MATERIALIZED (
    SELECT clock_timestamp() AS backend_now
)
SELECT
    entries.queue_state,
    entries.lease_owner,
    entries.lease_generation,
    entries.lease_expires_at,
    entries.cancel_requested_at,
    entries.attempt,
    attempts.lease_generation,
    attempts.lease_owner,
    attempts.finished_at,
    attempts.outcome,
    attempts.final_lease_expires_at,
    jobs.status,
    jobs.event_count,
    operation_clock.backend_now
FROM hecaton.queue_entries AS entries
JOIN hecaton.jobs AS jobs ON jobs.job_id = entries.job_id
LEFT JOIN hecaton.attempts AS attempts
    ON attempts.job_id = entries.job_id AND attempts.attempt = entries.attempt
CROSS JOIN operation_clock
WHERE entries.job_id = $1
FOR UPDATE OF entries, jobs
`, token.JobID))
	if errors.Is(err, queue.ErrNotFound) {
		return domain.Job{}, queue.ErrLeaseLost
	}
	if err != nil {
		return domain.Job{}, err
	}
	alreadyCompleted, err := projection.validate(token)
	if err != nil {
		return domain.Job{}, err
	}
	if alreadyCompleted {
		job, evidenceErr := readCompletionEvidence(ctx, tx, token)
		if evidenceErr != nil {
			return domain.Job{}, evidenceErr
		}
		return job, nil
	}

	var leasedBefore int64
	err = tx.QueryRowContext(ctx, `
SELECT leased
FROM hecaton.queue_counters
WHERE queue_name = $1
FOR UPDATE
`, DefaultQueueName).Scan(&leasedBefore)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Job{}, fmt.Errorf("%w: default queue counter is absent", queue.ErrSchemaIncompatible)
	}
	if err != nil {
		return domain.Job{}, classifyDatabaseError(ctx, "lock completion counter", err)
	}
	if leasedBefore <= 0 {
		return domain.Job{}, fmt.Errorf("%w: invalid leased counter", queue.ErrSchemaIncompatible)
	}

	nextSequence := projection.eventCount + 1
	job, err := scanJob(ctx, tx.QueryRowContext(ctx, `
WITH authoritative_lease AS MATERIALIZED (
    SELECT entries.job_id
    FROM hecaton.queue_entries AS entries
    JOIN hecaton.jobs AS jobs ON jobs.job_id = entries.job_id
    JOIN hecaton.attempts AS attempts
        ON attempts.job_id = entries.job_id AND attempts.attempt = $6
    WHERE
        entries.job_id = $1
        AND jobs.status = 'running'
        AND jobs.event_count = $7
        AND entries.queue_state = 'leased'
        AND entries.lease_owner = $2
        AND entries.lease_generation = $3
        AND entries.lease_expires_at = $4
        AND entries.cancel_requested_at IS NULL
        AND entries.attempt = $6
        AND entries.lease_expires_at > $5
        AND attempts.lease_generation = $3
        AND attempts.lease_owner = $2
        AND attempts.finished_at IS NULL
        AND attempts.outcome IS NULL
        AND attempts.final_lease_expires_at IS NULL
), inserted_event AS (
    INSERT INTO hecaton.events (
        job_id, sequence, event_type, event_data,
        attempt, lease_generation, created_at
    )
    SELECT $1, $8, 'terminal', $10::jsonb, $6, $3, $5
    FROM authoritative_lease
    RETURNING job_id
), finished_attempt AS (
    UPDATE hecaton.attempts AS attempts
    SET
        finished_at = $5,
        outcome = 'succeeded',
        failure_code = '',
        final_lease_expires_at = $4
    FROM inserted_event
    WHERE
        attempts.job_id = inserted_event.job_id
        AND attempts.attempt = $6
        AND attempts.lease_generation = $3
        AND attempts.lease_owner = $2
        AND attempts.finished_at IS NULL
        AND attempts.outcome IS NULL
        AND attempts.final_lease_expires_at IS NULL
    RETURNING attempts.job_id
), finished_job AS (
    UPDATE hecaton.jobs AS jobs
    SET
        status = 'succeeded',
        finished_at = $5,
        result = $9,
        error = '',
        event_count = $8
    FROM finished_attempt
    WHERE
        jobs.job_id = finished_attempt.job_id
        AND jobs.status = 'running'
        AND jobs.event_count = $7
    RETURNING
        jobs.job_id, jobs.status, jobs.prompt, jobs.model, jobs.sandbox,
        jobs.idempotency_key, jobs.request_hash, jobs.created_at,
        jobs.started_at, jobs.finished_at, jobs.result, jobs.error,
        jobs.event_count
), finished_queue AS (
    UPDATE hecaton.queue_entries AS entries
    SET
        queue_state = 'done',
        lease_owner = NULL,
        lease_expires_at = NULL,
        cancel_requested_at = NULL,
        updated_at = $5
    FROM finished_job
    WHERE
        entries.job_id = finished_job.job_id
        AND entries.queue_state = 'leased'
        AND entries.lease_owner = $2
        AND entries.lease_generation = $3
        AND entries.lease_expires_at = $4
        AND entries.cancel_requested_at IS NULL
        AND entries.attempt = $6
    RETURNING entries.job_id
), updated_counter AS (
    UPDATE hecaton.queue_counters AS counters
    SET leased = counters.leased - 1, updated_at = $5
    FROM finished_queue
    WHERE
        counters.queue_name = $12
        AND counters.leased = $11
        AND counters.leased > 0
    RETURNING counters.queue_name
)
SELECT
    finished_job.job_id, finished_job.status, finished_job.prompt,
    finished_job.model, finished_job.sandbox, finished_job.idempotency_key,
    finished_job.request_hash, finished_job.created_at,
    finished_job.started_at, finished_job.finished_at, finished_job.result,
    finished_job.error, finished_job.event_count
FROM finished_job
CROSS JOIN updated_counter
`, token.JobID, token.Owner, int64(token.Generation), token.ExpiresAt.UTC(), projection.backendNow,
		projection.attempt, projection.eventCount, nextSequence, completion.Result, succeededTerminalData,
		leasedBefore, DefaultQueueName))
	if errors.Is(err, queue.ErrNotFound) {
		return domain.Job{}, fmt.Errorf("%w: completion mutation affected no rows", queue.ErrBackendUnavailable)
	}
	if err != nil {
		return domain.Job{}, err
	}

	if err := tx.Commit(); err != nil {
		if confirmed, ok := completer.confirmCommitted(ctx, token, completion.Result, projection.backendNow, nextSequence); ok {
			return confirmed, nil
		}
		return domain.Job{}, classifyDatabaseError(ctx, "commit completion", err)
	}
	return job, nil
}

type completionProjection struct {
	state               queue.QueueState
	owner               sql.NullString
	generation          int64
	expiresAt           sql.NullTime
	cancelRequestedAt   sql.NullTime
	attempt             int64
	auditGeneration     sql.NullInt64
	auditOwner          sql.NullString
	auditFinishedAt     sql.NullTime
	auditOutcome        sql.NullString
	finalLeaseExpiresAt sql.NullTime
	jobStatus           domain.Status
	eventCount          int64
	backendNow          time.Time
}

func scanCompletionProjection(ctx context.Context, row rowScanner) (completionProjection, error) {
	var projection completionProjection
	var state, status string
	err := row.Scan(
		&state, &projection.owner, &projection.generation, &projection.expiresAt,
		&projection.cancelRequestedAt, &projection.attempt,
		&projection.auditGeneration, &projection.auditOwner, &projection.auditFinishedAt,
		&projection.auditOutcome, &projection.finalLeaseExpiresAt,
		&status, &projection.eventCount, &projection.backendNow,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return completionProjection{}, queue.ErrNotFound
	}
	if err != nil {
		return completionProjection{}, classifyDatabaseError(ctx, "lock completion lease", err)
	}
	if projection.generation < 0 || projection.attempt < 0 || projection.attempt > math.MaxInt32 || projection.eventCount < 0 {
		return completionProjection{}, fmt.Errorf("%w: invalid completion counters", queue.ErrSchemaIncompatible)
	}
	projection.state = queue.QueueState(state)
	projection.jobStatus = domain.Status(status)
	projection.backendNow = projection.backendNow.UTC()
	if projection.backendNow.IsZero() {
		return completionProjection{}, fmt.Errorf("%w: invalid completion backend clock", queue.ErrSchemaIncompatible)
	}
	for _, value := range []*sql.NullTime{&projection.expiresAt, &projection.cancelRequestedAt, &projection.auditFinishedAt, &projection.finalLeaseExpiresAt} {
		if value.Valid {
			value.Time = value.Time.UTC()
		}
	}
	return projection, nil
}

func (projection completionProjection) validate(token queue.LeaseToken) (bool, error) {
	switch projection.state {
	case queue.QueueDone:
		if projection.owner.Valid || projection.expiresAt.Valid || projection.cancelRequestedAt.Valid {
			return false, fmt.Errorf("%w: done queue entry retains lease state", queue.ErrSchemaIncompatible)
		}
		if projection.jobStatus == domain.StatusCanceled {
			return false, queue.ErrTerminal
		}
		if projection.jobStatus != domain.StatusSucceeded || projection.generation == 0 || projection.attempt == 0 ||
			!projection.auditGeneration.Valid || projection.auditGeneration.Int64 != projection.generation ||
			!projection.auditOwner.Valid || strings.TrimSpace(projection.auditOwner.String) == "" ||
			!projection.auditFinishedAt.Valid || projection.auditOutcome.String != "succeeded" ||
			!projection.finalLeaseExpiresAt.Valid || projection.eventCount == 0 {
			return false, fmt.Errorf("%w: succeeded queue entry has invalid completion audit", queue.ErrSchemaIncompatible)
		}
		if projection.auditOwner.String == token.Owner &&
			uint64(projection.generation) == token.Generation &&
			projection.finalLeaseExpiresAt.Time.Equal(token.ExpiresAt.UTC()) {
			return true, nil
		}
		return false, queue.ErrTerminal
	case queue.QueueDead:
		if projection.owner.Valid || projection.expiresAt.Valid || projection.jobStatus != domain.StatusFailed {
			return false, fmt.Errorf("%w: dead queue entry has invalid projection", queue.ErrSchemaIncompatible)
		}
		return false, queue.ErrTerminal
	case queue.QueueAvailable, queue.QueueRetryWait:
		if projection.jobStatus != domain.StatusQueued || projection.owner.Valid || projection.expiresAt.Valid {
			return false, fmt.Errorf("%w: waiting queue entry has invalid projection", queue.ErrSchemaIncompatible)
		}
		return false, queue.ErrLeaseLost
	case queue.QueueLeased:
		if projection.jobStatus != domain.StatusRunning || !projection.owner.Valid || !projection.expiresAt.Valid ||
			projection.generation == 0 || projection.attempt == 0 ||
			!projection.auditGeneration.Valid || projection.auditGeneration.Int64 != projection.generation ||
			!projection.auditOwner.Valid || projection.auditOwner.String != projection.owner.String ||
			projection.auditFinishedAt.Valid || projection.auditOutcome.Valid || projection.finalLeaseExpiresAt.Valid {
			return false, fmt.Errorf("%w: leased queue entry has invalid completion projection", queue.ErrSchemaIncompatible)
		}
	default:
		return false, fmt.Errorf("%w: unknown queue state", queue.ErrSchemaIncompatible)
	}

	if projection.owner.String != token.Owner || uint64(projection.generation) != token.Generation || !projection.expiresAt.Time.Equal(token.ExpiresAt.UTC()) {
		return false, queue.ErrLeaseLost
	}
	if projection.cancelRequestedAt.Valid {
		return false, queue.ErrCancelRequested
	}
	if !projection.expiresAt.Time.After(projection.backendNow) {
		return false, queue.ErrLeaseLost
	}
	if projection.eventCount == math.MaxInt64 {
		return false, fmt.Errorf("%w: event sequence exhausted", queue.ErrSchemaIncompatible)
	}
	return false, nil
}

type completionEvidence struct {
	job                 domain.Job
	jobStatus           string
	idempotencyKey      sql.NullString
	startedAt           sql.NullTime
	finishedAt          sql.NullTime
	eventCount          int64
	queueState          string
	queueOwner          sql.NullString
	queueGeneration     int64
	queueExpiresAt      sql.NullTime
	cancelRequestedAt   sql.NullTime
	queueAttempt        int64
	auditGeneration     int64
	auditOwner          string
	auditFinishedAt     time.Time
	auditOutcome        string
	finalLeaseExpiresAt time.Time
	eventSequence       int64
	eventType           string
	eventDataMatches    bool
	eventAttempt        int64
	eventGeneration     int64
	eventCreatedAt      time.Time
}

func readCompletionEvidence(ctx context.Context, queryer queryRower, token queue.LeaseToken) (domain.Job, error) {
	var evidence completionEvidence
	err := queryer.QueryRowContext(ctx, `
SELECT
    jobs.job_id, jobs.status, jobs.prompt, jobs.model, jobs.sandbox,
    jobs.idempotency_key, jobs.request_hash, jobs.created_at,
    jobs.started_at, jobs.finished_at, jobs.result, jobs.error, jobs.event_count,
    entries.queue_state, entries.lease_owner, entries.lease_generation,
    entries.lease_expires_at, entries.cancel_requested_at, entries.attempt,
    attempts.lease_generation, attempts.lease_owner, attempts.finished_at,
    attempts.outcome, attempts.final_lease_expires_at,
    events.sequence, events.event_type,
    events.event_data = $2::jsonb AS terminal_data_matches,
    events.attempt, events.lease_generation, events.created_at
FROM hecaton.jobs AS jobs
JOIN hecaton.queue_entries AS entries ON entries.job_id = jobs.job_id
JOIN hecaton.attempts AS attempts
    ON attempts.job_id = entries.job_id AND attempts.attempt = entries.attempt
JOIN hecaton.events AS events
    ON events.job_id = jobs.job_id AND events.sequence = jobs.event_count
WHERE jobs.job_id = $1
`, token.JobID, succeededTerminalData).Scan(
		&evidence.job.ID, &evidence.jobStatus, &evidence.job.Prompt, &evidence.job.Model,
		&evidence.job.Sandbox, &evidence.idempotencyKey, &evidence.job.RequestHash,
		&evidence.job.CreatedAt, &evidence.startedAt, &evidence.finishedAt,
		&evidence.job.Result, &evidence.job.Error, &evidence.eventCount,
		&evidence.queueState, &evidence.queueOwner, &evidence.queueGeneration,
		&evidence.queueExpiresAt, &evidence.cancelRequestedAt, &evidence.queueAttempt,
		&evidence.auditGeneration, &evidence.auditOwner, &evidence.auditFinishedAt,
		&evidence.auditOutcome, &evidence.finalLeaseExpiresAt,
		&evidence.eventSequence, &evidence.eventType, &evidence.eventDataMatches,
		&evidence.eventAttempt, &evidence.eventGeneration, &evidence.eventCreatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Job{}, fmt.Errorf("%w: completion evidence is absent", queue.ErrSchemaIncompatible)
	}
	if err != nil {
		return domain.Job{}, classifyDatabaseError(ctx, "read completion evidence", err)
	}

	evidence.job.Status = domain.Status(evidence.jobStatus)
	evidence.job.IdempotencyKey = evidence.idempotencyKey.String
	evidence.job.CreatedAt = evidence.job.CreatedAt.UTC()
	if evidence.startedAt.Valid {
		value := evidence.startedAt.Time.UTC()
		evidence.job.StartedAt = &value
	}
	if evidence.finishedAt.Valid {
		value := evidence.finishedAt.Time.UTC()
		evidence.job.FinishedAt = &value
	}
	if evidence.eventCount < 0 {
		return domain.Job{}, fmt.Errorf("%w: invalid completion evidence count", queue.ErrSchemaIncompatible)
	}
	evidence.job.EventCount = uint64(evidence.eventCount)
	finishedAt := evidence.auditFinishedAt.UTC()
	eventAt := evidence.eventCreatedAt.UTC()
	if !validJobProjection(evidence.job) || evidence.job.Status != domain.StatusSucceeded || evidence.job.Error != "" ||
		evidence.job.FinishedAt == nil || evidence.eventCount <= 0 ||
		evidence.queueState != string(queue.QueueDone) || evidence.queueOwner.Valid || evidence.queueExpiresAt.Valid || evidence.cancelRequestedAt.Valid ||
		evidence.queueGeneration != int64(token.Generation) || evidence.queueAttempt <= 0 ||
		evidence.auditGeneration != int64(token.Generation) || evidence.auditOwner != token.Owner || evidence.auditOutcome != "succeeded" ||
		!evidence.finalLeaseExpiresAt.UTC().Equal(token.ExpiresAt.UTC()) ||
		evidence.eventSequence != evidence.eventCount || evidence.eventType != "terminal" || !evidence.eventDataMatches ||
		evidence.eventAttempt != evidence.queueAttempt || evidence.eventGeneration != int64(token.Generation) ||
		!evidence.job.FinishedAt.Equal(finishedAt) || !finishedAt.Equal(eventAt) {
		return domain.Job{}, fmt.Errorf("%w: invalid completion evidence", queue.ErrSchemaIncompatible)
	}
	return evidence.job, nil
}

func (completer *Completer) confirmCommitted(ctx context.Context, token queue.LeaseToken, result string, finishedAt time.Time, sequence int64) (domain.Job, bool) {
	job, err := readCompletionEvidence(ctx, completer.db, token)
	return job, err == nil && job.Result == result && job.FinishedAt != nil && job.FinishedAt.Equal(finishedAt) && job.EventCount == uint64(sequence)
}
