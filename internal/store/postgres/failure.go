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

const (
	failedTerminalData   = `{"status":"failed"}`
	canceledTerminalData = `{"status":"canceled"}`
)

// Failer owns the fenced PostgreSQL retry, dead-letter, and cancellation
// transitions. No transaction remains open while a worker is running.
type Failer struct {
	db *sql.DB
}

func NewFailer(db *sql.DB) (*Failer, error) {
	if db == nil {
		return nil, errors.New("postgres failer requires a database handle")
	}
	return &Failer{db: db}, nil
}

func (failer *Failer) Fail(ctx context.Context, token queue.LeaseToken, failure queue.Failure) (queue.FailResult, error) {
	if token.JobID == "" || strings.TrimSpace(token.Owner) == "" || token.Generation == 0 || token.Generation > math.MaxInt64 || token.ExpiresAt.IsZero() {
		return queue.FailResult{}, errors.New("fail requires a complete supported lease token")
	}
	if failure.Class != queue.FailureRetryable && failure.Class != queue.FailurePermanent && failure.Class != queue.FailureCanceled {
		return queue.FailResult{}, errors.New("invalid failure class")
	}
	if !utf8.ValidString(failure.Code) || !utf8.ValidString(failure.Message) {
		return queue.FailResult{}, errors.New("failure code and message must be valid UTF-8")
	}
	code := strings.TrimSpace(failure.Code)
	if code == "" {
		code = string(failure.Class)
	}
	if len(code) > 128 {
		return queue.FailResult{}, errors.New("failure code must be at most 128 bytes")
	}
	message := truncateUTF8(failure.Message, 1024)
	if failure.Class == queue.FailureCanceled && message == "" {
		message = "canceled"
	}
	if err := ctx.Err(); err != nil {
		return queue.FailResult{}, err
	}

	tx, err := failer.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return queue.FailResult{}, classifyDatabaseError(ctx, "begin failure transition", err)
	}
	defer func() { _ = tx.Rollback() }()

	projection, err := scanFailureProjection(ctx, tx.QueryRowContext(ctx, `
WITH failure_clock AS MATERIALIZED (
    SELECT clock_timestamp() AS backend_now
)
SELECT
    entries.queue_state,
    entries.lease_owner,
    entries.lease_generation,
    entries.lease_expires_at,
    entries.cancel_requested_at,
    entries.attempt,
    entries.max_attempts,
    attempts.lease_generation,
    attempts.lease_owner,
    attempts.finished_at,
    attempts.outcome,
    attempts.final_lease_expires_at,
    jobs.status,
    jobs.event_count,
    failure_clock.backend_now
FROM hecaton.queue_entries AS entries
JOIN hecaton.jobs AS jobs ON jobs.job_id = entries.job_id
LEFT JOIN hecaton.attempts AS attempts
    ON attempts.job_id = entries.job_id AND attempts.attempt = entries.attempt
CROSS JOIN failure_clock
WHERE entries.job_id = $1
FOR UPDATE OF entries, jobs
`, token.JobID))
	if errors.Is(err, queue.ErrNotFound) {
		return queue.FailResult{}, queue.ErrLeaseLost
	}
	if err != nil {
		return queue.FailResult{}, err
	}
	terminalOutcome, alreadyTerminal, err := projection.validate(token, failure.Class == queue.FailureCanceled)
	if err != nil {
		return queue.FailResult{}, err
	}
	if alreadyTerminal {
		evidence, evidenceErr := readTerminalFailureEvidence(ctx, tx, token)
		if evidenceErr != nil {
			return queue.FailResult{}, evidenceErr
		}
		if evidence.outcome != terminalOutcome {
			return queue.FailResult{}, fmt.Errorf("%w: terminal failure outcome mismatch", queue.ErrSchemaIncompatible)
		}
		return queue.FailResult{Job: evidence.job, Outcome: evidence.outcome}, nil
	}

	counters, err := lockFailureCounters(ctx, tx)
	if err != nil {
		return queue.FailResult{}, err
	}

	if failure.Class == queue.FailureRetryable && projection.attempt < projection.maxAttempts {
		retryAt := failure.RetryAt.UTC()
		if failure.RetryAt.IsZero() || retryAt.Before(projection.backendNow) {
			retryAt = projection.backendNow
		}
		job, mutationErr := failer.retry(ctx, tx, token, projection, counters, code, message, retryAt)
		if mutationErr != nil {
			return queue.FailResult{}, mutationErr
		}
		if commitErr := tx.Commit(); commitErr != nil {
			confirmed, ok := failer.confirmRetry(ctx, token, code, message, projection.backendNow, retryAt, projection.eventCount)
			if ok {
				return queue.FailResult{Job: confirmed, Outcome: queue.FailRetried}, nil
			}
			return queue.FailResult{}, classifyDatabaseError(ctx, "commit retry transition", commitErr)
		}
		return queue.FailResult{Job: job, Outcome: queue.FailRetried}, nil
	}

	status := domain.StatusFailed
	outcome := queue.FailDead
	attemptOutcome := string(failure.Class)
	terminalData := failedTerminalData
	deadDelta := int64(1)
	if failure.Class == queue.FailureCanceled {
		status = domain.StatusCanceled
		outcome = queue.FailCanceled
		attemptOutcome = string(queue.FailureCanceled)
		terminalData = canceledTerminalData
		deadDelta = 0
	}
	job, mutationErr := failer.terminal(ctx, tx, token, projection, counters, code, message, status, attemptOutcome, terminalData, deadDelta)
	if mutationErr != nil {
		return queue.FailResult{}, mutationErr
	}
	if commitErr := tx.Commit(); commitErr != nil {
		evidence, evidenceErr := readTerminalFailureEvidence(ctx, failer.db, token)
		if evidenceErr == nil && evidence.outcome == outcome && evidence.code == code && evidence.job.Error == message &&
			evidence.finishedAt.Equal(projection.backendNow) && evidence.job.EventCount == uint64(projection.eventCount+1) {
			return queue.FailResult{Job: evidence.job, Outcome: evidence.outcome}, nil
		}
		return queue.FailResult{}, classifyDatabaseError(ctx, "commit terminal failure", commitErr)
	}
	return queue.FailResult{Job: job, Outcome: outcome}, nil
}

type failureProjection struct {
	state               queue.QueueState
	owner               sql.NullString
	generation          int64
	expiresAt           sql.NullTime
	cancelRequestedAt   sql.NullTime
	attempt             int64
	maxAttempts         int64
	auditGeneration     sql.NullInt64
	auditOwner          sql.NullString
	auditFinishedAt     sql.NullTime
	auditOutcome        sql.NullString
	finalLeaseExpiresAt sql.NullTime
	jobStatus           domain.Status
	eventCount          int64
	backendNow          time.Time
}

func scanFailureProjection(ctx context.Context, row rowScanner) (failureProjection, error) {
	var projection failureProjection
	var state, status string
	err := row.Scan(
		&state, &projection.owner, &projection.generation, &projection.expiresAt,
		&projection.cancelRequestedAt, &projection.attempt, &projection.maxAttempts,
		&projection.auditGeneration, &projection.auditOwner, &projection.auditFinishedAt,
		&projection.auditOutcome, &projection.finalLeaseExpiresAt,
		&status, &projection.eventCount, &projection.backendNow,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return failureProjection{}, queue.ErrNotFound
	}
	if err != nil {
		return failureProjection{}, classifyDatabaseError(ctx, "lock failure lease", err)
	}
	if projection.generation < 0 || projection.attempt < 0 || projection.attempt > math.MaxInt32 ||
		projection.maxAttempts <= 0 || projection.maxAttempts > math.MaxInt32 || projection.attempt > projection.maxAttempts || projection.eventCount < 0 {
		return failureProjection{}, fmt.Errorf("%w: invalid failure counters", queue.ErrSchemaIncompatible)
	}
	projection.state = queue.QueueState(state)
	projection.jobStatus = domain.Status(status)
	projection.backendNow = projection.backendNow.UTC()
	if projection.backendNow.IsZero() {
		return failureProjection{}, fmt.Errorf("%w: invalid failure backend clock", queue.ErrSchemaIncompatible)
	}
	for _, value := range []*sql.NullTime{&projection.expiresAt, &projection.cancelRequestedAt, &projection.auditFinishedAt, &projection.finalLeaseExpiresAt} {
		if value.Valid {
			value.Time = value.Time.UTC()
		}
	}
	return projection, nil
}

func (projection failureProjection) validate(token queue.LeaseToken, allowCancellation bool) (queue.FailOutcome, bool, error) {
	switch projection.state {
	case queue.QueueDone:
		if projection.owner.Valid || projection.expiresAt.Valid || projection.cancelRequestedAt.Valid || projection.jobStatus != domain.StatusCanceled ||
			projection.generation == 0 || projection.attempt == 0 || !projection.auditGeneration.Valid || projection.auditGeneration.Int64 != projection.generation ||
			!projection.auditOwner.Valid || strings.TrimSpace(projection.auditOwner.String) == "" || !projection.auditFinishedAt.Valid ||
			projection.auditOutcome.String != string(queue.FailureCanceled) || !projection.finalLeaseExpiresAt.Valid || projection.eventCount == 0 {
			return "", false, fmt.Errorf("%w: canceled failure projection is invalid", queue.ErrSchemaIncompatible)
		}
		if projection.auditOwner.String == token.Owner && uint64(projection.generation) == token.Generation && projection.finalLeaseExpiresAt.Time.Equal(token.ExpiresAt.UTC()) {
			return queue.FailCanceled, true, nil
		}
		return "", false, queue.ErrTerminal
	case queue.QueueDead:
		if projection.owner.Valid || projection.expiresAt.Valid || projection.cancelRequestedAt.Valid || projection.jobStatus != domain.StatusFailed ||
			projection.generation == 0 || projection.attempt == 0 || !projection.auditGeneration.Valid || projection.auditGeneration.Int64 != projection.generation ||
			!projection.auditOwner.Valid || strings.TrimSpace(projection.auditOwner.String) == "" || !projection.auditFinishedAt.Valid ||
			(projection.auditOutcome.String != string(queue.FailureRetryable) && projection.auditOutcome.String != string(queue.FailurePermanent)) ||
			!projection.finalLeaseExpiresAt.Valid || projection.eventCount == 0 {
			return "", false, fmt.Errorf("%w: dead failure projection is invalid", queue.ErrSchemaIncompatible)
		}
		if projection.auditOwner.String == token.Owner && uint64(projection.generation) == token.Generation && projection.finalLeaseExpiresAt.Time.Equal(token.ExpiresAt.UTC()) {
			return queue.FailDead, true, nil
		}
		return "", false, queue.ErrTerminal
	case queue.QueueAvailable, queue.QueueRetryWait:
		if projection.jobStatus != domain.StatusQueued || projection.owner.Valid || projection.expiresAt.Valid || projection.cancelRequestedAt.Valid {
			return "", false, fmt.Errorf("%w: waiting failure projection is invalid", queue.ErrSchemaIncompatible)
		}
		return "", false, queue.ErrLeaseLost
	case queue.QueueLeased:
		if projection.jobStatus != domain.StatusRunning || !projection.owner.Valid || !projection.expiresAt.Valid || projection.generation == 0 || projection.attempt == 0 ||
			!projection.auditGeneration.Valid || projection.auditGeneration.Int64 != projection.generation ||
			!projection.auditOwner.Valid || projection.auditOwner.String != projection.owner.String ||
			projection.auditFinishedAt.Valid || projection.auditOutcome.Valid || projection.finalLeaseExpiresAt.Valid {
			return "", false, fmt.Errorf("%w: leased failure projection is invalid", queue.ErrSchemaIncompatible)
		}
	default:
		return "", false, fmt.Errorf("%w: unknown failure queue state", queue.ErrSchemaIncompatible)
	}

	if projection.owner.String != token.Owner || uint64(projection.generation) != token.Generation || !projection.expiresAt.Time.Equal(token.ExpiresAt.UTC()) {
		return "", false, queue.ErrLeaseLost
	}
	if projection.cancelRequestedAt.Valid && !allowCancellation {
		return "", false, queue.ErrCancelRequested
	}
	if !projection.expiresAt.Time.After(projection.backendNow) {
		return "", false, queue.ErrLeaseLost
	}
	return "", false, nil
}

type failureCounters struct {
	waiting   int64
	leased    int64
	retryWait int64
	dead      int64
}

func lockFailureCounters(ctx context.Context, tx *sql.Tx) (failureCounters, error) {
	var counters failureCounters
	err := tx.QueryRowContext(ctx, `
SELECT waiting, leased, retry_wait, dead
FROM hecaton.queue_counters
WHERE queue_name = $1
FOR UPDATE
`, DefaultQueueName).Scan(&counters.waiting, &counters.leased, &counters.retryWait, &counters.dead)
	if errors.Is(err, sql.ErrNoRows) {
		return failureCounters{}, fmt.Errorf("%w: default queue counter is absent", queue.ErrSchemaIncompatible)
	}
	if err != nil {
		return failureCounters{}, classifyDatabaseError(ctx, "lock failure counters", err)
	}
	if counters.waiting < 0 || counters.leased <= 0 || counters.retryWait < 0 || counters.dead < 0 {
		return failureCounters{}, fmt.Errorf("%w: invalid failure counters", queue.ErrSchemaIncompatible)
	}
	return counters, nil
}

func (failer *Failer) retry(ctx context.Context, tx *sql.Tx, token queue.LeaseToken, projection failureProjection, counters failureCounters, code, message string, retryAt time.Time) (domain.Job, error) {
	job, err := scanJob(ctx, tx.QueryRowContext(ctx, `
WITH retry_lease AS MATERIALIZED (
    SELECT entries.job_id
    FROM hecaton.queue_entries AS entries
    JOIN hecaton.jobs AS jobs ON jobs.job_id = entries.job_id
    JOIN hecaton.attempts AS attempts ON attempts.job_id = entries.job_id AND attempts.attempt = $6
    WHERE entries.job_id = $1 AND jobs.status = 'running' AND jobs.event_count = $7
      AND entries.queue_state = 'leased' AND entries.lease_owner = $2
      AND entries.lease_generation = $3 AND entries.lease_expires_at = $4
      AND entries.cancel_requested_at IS NULL AND entries.attempt = $6
      AND entries.attempt < entries.max_attempts AND entries.lease_expires_at > $5
      AND attempts.lease_generation = $3 AND attempts.lease_owner = $2
      AND attempts.finished_at IS NULL AND attempts.outcome IS NULL
      AND attempts.final_lease_expires_at IS NULL
), finished_attempt AS (
    UPDATE hecaton.attempts AS attempts
    SET finished_at = $5, outcome = 'retryable', failure_code = $8,
        final_lease_expires_at = $4
    FROM retry_lease
    WHERE attempts.job_id = retry_lease.job_id AND attempts.attempt = $6
      AND attempts.lease_generation = $3 AND attempts.lease_owner = $2
      AND attempts.finished_at IS NULL AND attempts.outcome IS NULL
      AND attempts.final_lease_expires_at IS NULL
    RETURNING attempts.job_id
), requeued_job AS (
    UPDATE hecaton.jobs AS jobs
    SET status = 'queued', started_at = NULL, finished_at = NULL,
        result = '', error = $9
    FROM finished_attempt
    WHERE jobs.job_id = finished_attempt.job_id AND jobs.status = 'running'
      AND jobs.event_count = $7
    RETURNING jobs.job_id, jobs.status, jobs.prompt, jobs.model, jobs.sandbox,
      jobs.idempotency_key, jobs.request_hash, jobs.created_at, jobs.started_at,
      jobs.finished_at, jobs.result, jobs.error, jobs.event_count
), requeued_entry AS (
    UPDATE hecaton.queue_entries AS entries
    SET queue_state = 'retry_wait', available_at = $10, lease_owner = NULL,
        lease_expires_at = NULL, cancel_requested_at = NULL,
        last_failure_code = $8, updated_at = $5
    FROM requeued_job
    WHERE entries.job_id = requeued_job.job_id AND entries.queue_state = 'leased'
      AND entries.lease_owner = $2 AND entries.lease_generation = $3
      AND entries.lease_expires_at = $4 AND entries.cancel_requested_at IS NULL
      AND entries.attempt = $6
    RETURNING entries.job_id
), updated_counter AS (
    UPDATE hecaton.queue_counters AS counters
    SET waiting = counters.waiting + 1, leased = counters.leased - 1,
        retry_wait = counters.retry_wait + 1, updated_at = $5
    FROM requeued_entry
    WHERE counters.queue_name = $15 AND counters.waiting = $11
      AND counters.leased = $12 AND counters.retry_wait = $13
      AND counters.dead = $14 AND counters.leased > 0
    RETURNING counters.queue_name
)
SELECT requeued_job.job_id, requeued_job.status, requeued_job.prompt,
  requeued_job.model, requeued_job.sandbox, requeued_job.idempotency_key,
  requeued_job.request_hash, requeued_job.created_at, requeued_job.started_at,
  requeued_job.finished_at, requeued_job.result, requeued_job.error,
  requeued_job.event_count
FROM requeued_job CROSS JOIN updated_counter
`, token.JobID, token.Owner, int64(token.Generation), token.ExpiresAt.UTC(), projection.backendNow,
		projection.attempt, projection.eventCount, code, message, retryAt,
		counters.waiting, counters.leased, counters.retryWait, counters.dead, DefaultQueueName))
	if errors.Is(err, queue.ErrNotFound) {
		return domain.Job{}, fmt.Errorf("%w: retry mutation affected no rows", queue.ErrBackendUnavailable)
	}
	return job, err
}

func (failer *Failer) terminal(ctx context.Context, tx *sql.Tx, token queue.LeaseToken, projection failureProjection, counters failureCounters, code, message string, status domain.Status, attemptOutcome, terminalData string, deadDelta int64) (domain.Job, error) {
	nextSequence := projection.eventCount + 1
	if nextSequence <= 0 {
		return domain.Job{}, fmt.Errorf("%w: event sequence exhausted", queue.ErrSchemaIncompatible)
	}
	allowCancellation := status == domain.StatusCanceled
	job, err := scanJob(ctx, tx.QueryRowContext(ctx, `
WITH terminal_lease AS MATERIALIZED (
    SELECT entries.job_id
    FROM hecaton.queue_entries AS entries
    JOIN hecaton.jobs AS jobs ON jobs.job_id = entries.job_id
    JOIN hecaton.attempts AS attempts ON attempts.job_id = entries.job_id AND attempts.attempt = $6
    WHERE entries.job_id = $1 AND jobs.status = 'running' AND jobs.event_count = $7
      AND entries.queue_state = 'leased' AND entries.lease_owner = $2
      AND entries.lease_generation = $3 AND entries.lease_expires_at = $4
      AND ($14::boolean OR entries.cancel_requested_at IS NULL)
      AND entries.attempt = $6 AND entries.lease_expires_at > $5
      AND attempts.lease_generation = $3 AND attempts.lease_owner = $2
      AND attempts.finished_at IS NULL AND attempts.outcome IS NULL
      AND attempts.final_lease_expires_at IS NULL
), inserted_event AS (
    INSERT INTO hecaton.events (job_id, sequence, event_type, event_data,
      attempt, lease_generation, created_at)
    SELECT $1, $8, 'terminal', $12::jsonb, $6, $3, $5 FROM terminal_lease
    RETURNING job_id
), finished_attempt AS (
    UPDATE hecaton.attempts AS attempts
    SET finished_at = $5, outcome = $9, failure_code = $10,
        final_lease_expires_at = $4
    FROM inserted_event
    WHERE attempts.job_id = inserted_event.job_id AND attempts.attempt = $6
      AND attempts.lease_generation = $3 AND attempts.lease_owner = $2
      AND attempts.finished_at IS NULL AND attempts.outcome IS NULL
      AND attempts.final_lease_expires_at IS NULL
    RETURNING attempts.job_id
), finished_job AS (
    UPDATE hecaton.jobs AS jobs
    SET status = $11, finished_at = $5, result = '', error = $13,
        event_count = $8
    FROM finished_attempt
    WHERE jobs.job_id = finished_attempt.job_id AND jobs.status = 'running'
      AND jobs.event_count = $7
    RETURNING jobs.job_id, jobs.status, jobs.prompt, jobs.model, jobs.sandbox,
      jobs.idempotency_key, jobs.request_hash, jobs.created_at, jobs.started_at,
      jobs.finished_at, jobs.result, jobs.error, jobs.event_count
), finished_queue AS (
    UPDATE hecaton.queue_entries AS entries
    SET queue_state = CASE WHEN $11 = 'failed' THEN 'dead' ELSE 'done' END,
        lease_owner = NULL, lease_expires_at = NULL, cancel_requested_at = NULL,
        last_failure_code = $10, updated_at = $5
    FROM finished_job
    WHERE entries.job_id = finished_job.job_id AND entries.queue_state = 'leased'
      AND entries.lease_owner = $2 AND entries.lease_generation = $3
      AND entries.lease_expires_at = $4
      AND ($14::boolean OR entries.cancel_requested_at IS NULL)
      AND entries.attempt = $6
    RETURNING entries.job_id
), inserted_dead_letter AS (
    INSERT INTO hecaton.dead_letters (job_id, final_generation, attempts,
      failure_class, failure_code, failure_message, dead_at)
    SELECT job_id, $3, $6, $9, $10, $13, $5
    FROM finished_queue WHERE $11 = 'failed'
    RETURNING job_id
), terminal_gate AS (
    SELECT job_id FROM finished_queue WHERE $11 = 'canceled'
    UNION ALL
    SELECT job_id FROM inserted_dead_letter
), updated_counter AS (
    UPDATE hecaton.queue_counters AS counters
    SET leased = counters.leased - 1, dead = counters.dead + $15,
        updated_at = $5
    FROM terminal_gate
    WHERE counters.queue_name = $20 AND counters.waiting = $16
      AND counters.leased = $17 AND counters.retry_wait = $18
      AND counters.dead = $19 AND counters.leased > 0
    RETURNING counters.queue_name
)
SELECT finished_job.job_id, finished_job.status, finished_job.prompt,
  finished_job.model, finished_job.sandbox, finished_job.idempotency_key,
  finished_job.request_hash, finished_job.created_at, finished_job.started_at,
  finished_job.finished_at, finished_job.result, finished_job.error,
  finished_job.event_count
FROM finished_job CROSS JOIN updated_counter
`, token.JobID, token.Owner, int64(token.Generation), token.ExpiresAt.UTC(), projection.backendNow,
		projection.attempt, projection.eventCount, nextSequence, attemptOutcome, code, string(status), terminalData, message,
		allowCancellation, deadDelta, counters.waiting, counters.leased, counters.retryWait, counters.dead, DefaultQueueName))
	if errors.Is(err, queue.ErrNotFound) {
		return domain.Job{}, fmt.Errorf("%w: terminal failure mutation affected no rows", queue.ErrBackendUnavailable)
	}
	return job, err
}

type retryEvidence struct {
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
	availableAt         time.Time
	lastFailureCode     string
	auditGeneration     int64
	auditOwner          string
	auditFinishedAt     time.Time
	auditOutcome        string
	auditFailureCode    string
	finalLeaseExpiresAt time.Time
}

func (failer *Failer) confirmRetry(ctx context.Context, token queue.LeaseToken, code, message string, finishedAt, retryAt time.Time, eventCount int64) (domain.Job, bool) {
	var evidence retryEvidence
	err := failer.db.QueryRowContext(ctx, `
SELECT jobs.job_id, jobs.status, jobs.prompt, jobs.model, jobs.sandbox,
  jobs.idempotency_key, jobs.request_hash, jobs.created_at, jobs.started_at,
  jobs.finished_at, jobs.result, jobs.error, jobs.event_count,
  entries.queue_state, entries.lease_owner, entries.lease_generation,
  entries.lease_expires_at, entries.cancel_requested_at, entries.attempt,
  entries.available_at, entries.last_failure_code,
  attempts.lease_generation, attempts.lease_owner, attempts.finished_at,
  attempts.outcome, attempts.failure_code, attempts.final_lease_expires_at
FROM hecaton.jobs AS jobs
JOIN hecaton.queue_entries AS entries ON entries.job_id = jobs.job_id
JOIN hecaton.attempts AS attempts
  ON attempts.job_id = entries.job_id AND attempts.attempt = entries.attempt
WHERE jobs.job_id = $1
`, token.JobID).Scan(
		&evidence.job.ID, &evidence.jobStatus, &evidence.job.Prompt, &evidence.job.Model,
		&evidence.job.Sandbox, &evidence.idempotencyKey, &evidence.job.RequestHash,
		&evidence.job.CreatedAt, &evidence.startedAt, &evidence.finishedAt,
		&evidence.job.Result, &evidence.job.Error, &evidence.eventCount,
		&evidence.queueState, &evidence.queueOwner, &evidence.queueGeneration,
		&evidence.queueExpiresAt, &evidence.cancelRequestedAt, &evidence.queueAttempt,
		&evidence.availableAt, &evidence.lastFailureCode, &evidence.auditGeneration,
		&evidence.auditOwner, &evidence.auditFinishedAt, &evidence.auditOutcome,
		&evidence.auditFailureCode, &evidence.finalLeaseExpiresAt,
	)
	if err != nil {
		return domain.Job{}, false
	}
	evidence.job.Status = domain.Status(evidence.jobStatus)
	evidence.job.IdempotencyKey = evidence.idempotencyKey.String
	evidence.job.CreatedAt = evidence.job.CreatedAt.UTC()
	if evidence.eventCount < 0 {
		return domain.Job{}, false
	}
	evidence.job.EventCount = uint64(evidence.eventCount)
	valid := validJobProjection(evidence.job) && evidence.job.Status == domain.StatusQueued &&
		!evidence.startedAt.Valid && !evidence.finishedAt.Valid && evidence.job.StartedAt == nil && evidence.job.FinishedAt == nil &&
		evidence.job.Result == "" && evidence.job.Error == message &&
		evidence.eventCount == eventCount && evidence.queueState == string(queue.QueueRetryWait) &&
		!evidence.queueOwner.Valid && !evidence.queueExpiresAt.Valid && !evidence.cancelRequestedAt.Valid &&
		evidence.queueGeneration == int64(token.Generation) && evidence.queueAttempt > 0 &&
		evidence.availableAt.UTC().Equal(retryAt) && evidence.lastFailureCode == code &&
		evidence.auditGeneration == int64(token.Generation) && evidence.auditOwner == token.Owner &&
		evidence.auditFinishedAt.UTC().Equal(finishedAt) && evidence.auditOutcome == string(queue.FailureRetryable) &&
		evidence.auditFailureCode == code && evidence.finalLeaseExpiresAt.UTC().Equal(token.ExpiresAt.UTC())
	return evidence.job, valid
}

type terminalFailureEvidence struct {
	job        domain.Job
	outcome    queue.FailOutcome
	code       string
	finishedAt time.Time
}

func readTerminalFailureEvidence(ctx context.Context, queryer queryRower, token queue.LeaseToken) (terminalFailureEvidence, error) {
	var evidence completionEvidence
	var queueFailureCode, auditFailureCode string
	var deadGeneration, deadAttempt sql.NullInt64
	var deadClass, deadCode, deadMessage sql.NullString
	var deadAt sql.NullTime
	err := queryer.QueryRowContext(ctx, `
SELECT jobs.job_id, jobs.status, jobs.prompt, jobs.model, jobs.sandbox,
  jobs.idempotency_key, jobs.request_hash, jobs.created_at, jobs.started_at,
  jobs.finished_at, jobs.result, jobs.error, jobs.event_count,
  entries.queue_state, entries.lease_owner, entries.lease_generation,
  entries.lease_expires_at, entries.cancel_requested_at, entries.attempt,
  entries.last_failure_code,
  attempts.lease_generation, attempts.lease_owner, attempts.finished_at,
  attempts.outcome, attempts.failure_code, attempts.final_lease_expires_at,
  events.sequence, events.event_type,
  events.event_data = jsonb_build_object('status', jobs.status) AS terminal_data_matches,
  events.attempt, events.lease_generation, events.created_at,
  dead.final_generation, dead.attempts, dead.failure_class, dead.failure_code,
  dead.failure_message, dead.dead_at
FROM hecaton.jobs AS jobs
JOIN hecaton.queue_entries AS entries ON entries.job_id = jobs.job_id
JOIN hecaton.attempts AS attempts
  ON attempts.job_id = entries.job_id AND attempts.attempt = entries.attempt
JOIN hecaton.events AS events
  ON events.job_id = jobs.job_id AND events.sequence = jobs.event_count
LEFT JOIN hecaton.dead_letters AS dead ON dead.job_id = jobs.job_id
WHERE jobs.job_id = $1
`, token.JobID).Scan(
		&evidence.job.ID, &evidence.jobStatus, &evidence.job.Prompt, &evidence.job.Model,
		&evidence.job.Sandbox, &evidence.idempotencyKey, &evidence.job.RequestHash,
		&evidence.job.CreatedAt, &evidence.startedAt, &evidence.finishedAt,
		&evidence.job.Result, &evidence.job.Error, &evidence.eventCount,
		&evidence.queueState, &evidence.queueOwner, &evidence.queueGeneration,
		&evidence.queueExpiresAt, &evidence.cancelRequestedAt, &evidence.queueAttempt,
		&queueFailureCode, &evidence.auditGeneration, &evidence.auditOwner,
		&evidence.auditFinishedAt, &evidence.auditOutcome, &auditFailureCode,
		&evidence.finalLeaseExpiresAt, &evidence.eventSequence, &evidence.eventType,
		&evidence.eventDataMatches, &evidence.eventAttempt, &evidence.eventGeneration,
		&evidence.eventCreatedAt, &deadGeneration, &deadAttempt, &deadClass,
		&deadCode, &deadMessage, &deadAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return terminalFailureEvidence{}, fmt.Errorf("%w: terminal failure evidence is absent", queue.ErrSchemaIncompatible)
	}
	if err != nil {
		return terminalFailureEvidence{}, classifyDatabaseError(ctx, "read terminal failure evidence", err)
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
	if evidence.eventCount <= 0 {
		return terminalFailureEvidence{}, fmt.Errorf("%w: invalid terminal failure count", queue.ErrSchemaIncompatible)
	}
	evidence.job.EventCount = uint64(evidence.eventCount)
	finishedAt := evidence.auditFinishedAt.UTC()
	baseValid := validJobProjection(evidence.job) && evidence.job.FinishedAt != nil && evidence.job.Result == "" &&
		!evidence.queueOwner.Valid && !evidence.queueExpiresAt.Valid && !evidence.cancelRequestedAt.Valid &&
		evidence.queueGeneration == int64(token.Generation) && evidence.queueAttempt > 0 &&
		evidence.auditGeneration == int64(token.Generation) && evidence.auditOwner == token.Owner &&
		evidence.finalLeaseExpiresAt.UTC().Equal(token.ExpiresAt.UTC()) && queueFailureCode == auditFailureCode &&
		evidence.eventSequence == evidence.eventCount && evidence.eventType == "terminal" && evidence.eventDataMatches &&
		evidence.eventAttempt == evidence.queueAttempt && evidence.eventGeneration == int64(token.Generation) &&
		evidence.job.FinishedAt.Equal(finishedAt) && evidence.eventCreatedAt.UTC().Equal(finishedAt)
	if !baseValid {
		return terminalFailureEvidence{}, fmt.Errorf("%w: invalid terminal failure evidence", queue.ErrSchemaIncompatible)
	}

	result := terminalFailureEvidence{job: evidence.job, code: queueFailureCode, finishedAt: finishedAt}
	switch evidence.job.Status {
	case domain.StatusCanceled:
		if evidence.queueState != string(queue.QueueDone) || evidence.auditOutcome != string(queue.FailureCanceled) ||
			deadGeneration.Valid || deadAttempt.Valid || deadClass.Valid || deadCode.Valid || deadMessage.Valid || deadAt.Valid {
			return terminalFailureEvidence{}, fmt.Errorf("%w: invalid canceled failure evidence", queue.ErrSchemaIncompatible)
		}
		result.outcome = queue.FailCanceled
	case domain.StatusFailed:
		if evidence.queueState != string(queue.QueueDead) ||
			(evidence.auditOutcome != string(queue.FailureRetryable) && evidence.auditOutcome != string(queue.FailurePermanent)) ||
			!deadGeneration.Valid || deadGeneration.Int64 != int64(token.Generation) || !deadAttempt.Valid || deadAttempt.Int64 != evidence.queueAttempt ||
			!deadClass.Valid || deadClass.String != evidence.auditOutcome || !deadCode.Valid || deadCode.String != queueFailureCode ||
			!deadMessage.Valid || deadMessage.String != evidence.job.Error || !deadAt.Valid || !deadAt.Time.UTC().Equal(finishedAt) {
			return terminalFailureEvidence{}, fmt.Errorf("%w: invalid dead failure evidence", queue.ErrSchemaIncompatible)
		}
		result.outcome = queue.FailDead
	default:
		return terminalFailureEvidence{}, fmt.Errorf("%w: invalid terminal failure status", queue.ErrSchemaIncompatible)
	}
	return result, nil
}

func truncateUTF8(value string, limit int) string {
	if len(value) <= limit {
		return value
	}
	value = value[:limit]
	for !utf8.ValidString(value) {
		value = value[:len(value)-1]
	}
	return value
}
