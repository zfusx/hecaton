package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
	queue "github.com/zfusx/hecaton/internal/store"
)

const queuedCancellationMessage = "canceled before execution"

// Canceler owns API-side PostgreSQL cancellation. Waiting work becomes
// terminal immediately; leased work receives a durable cancellation request
// for its fenced worker to finish.
type Canceler struct {
	db *sql.DB
}

func NewCanceler(db *sql.DB) (*Canceler, error) {
	if db == nil {
		return nil, errors.New("postgres canceler requires a database handle")
	}
	return &Canceler{db: db}, nil
}

func (canceler *Canceler) Cancel(ctx context.Context, jobID string) (queue.CancelResult, error) {
	if strings.TrimSpace(jobID) == "" {
		return queue.CancelResult{}, errors.New("cancel requires a job id")
	}
	if err := ctx.Err(); err != nil {
		return queue.CancelResult{}, err
	}

	tx, err := canceler.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return queue.CancelResult{}, classifyDatabaseError(ctx, "begin cancellation", err)
	}
	defer func() { _ = tx.Rollback() }()

	projection, err := scanFailureProjection(ctx, tx.QueryRowContext(ctx, `
WITH cancellation_clock AS MATERIALIZED (
    SELECT clock_timestamp() AS backend_now
)
SELECT
    entries.queue_state, entries.lease_owner, entries.lease_generation,
    entries.lease_expires_at, entries.cancel_requested_at, entries.attempt,
    entries.max_attempts, attempts.lease_generation, attempts.lease_owner,
    attempts.finished_at, attempts.outcome, attempts.final_lease_expires_at,
    jobs.status, jobs.event_count, cancellation_clock.backend_now
FROM hecaton.queue_entries AS entries
JOIN hecaton.jobs AS jobs ON jobs.job_id = entries.job_id
LEFT JOIN hecaton.attempts AS attempts
    ON attempts.job_id = entries.job_id AND attempts.attempt = entries.attempt
CROSS JOIN cancellation_clock
WHERE entries.job_id = $1
FOR UPDATE OF entries, jobs
`, jobID))
	if errors.Is(err, queue.ErrNotFound) {
		return queue.CancelResult{}, queue.ErrNotFound
	}
	if err != nil {
		return queue.CancelResult{}, err
	}
	mode, err := validateCancellationProjection(projection)
	if err != nil {
		return queue.CancelResult{}, err
	}

	switch mode {
	case cancellationTerminal:
		job, readErr := readPostgresJob(ctx, tx, jobID)
		if readErr != nil {
			return queue.CancelResult{}, readErr
		}
		return queue.CancelResult{Job: job, AlreadyTerminal: true}, nil
	case cancellationAlreadyRequested:
		job, readErr := readPostgresJob(ctx, tx, jobID)
		if readErr != nil {
			return queue.CancelResult{}, readErr
		}
		return queue.CancelResult{Job: job, Requested: true}, nil
	case cancellationRequestLease:
		job, requestErr := canceler.requestLeaseCancellation(ctx, tx, projection, jobID)
		if requestErr != nil {
			return queue.CancelResult{}, requestErr
		}
		if commitErr := tx.Commit(); commitErr != nil {
			if confirmed, ok := canceler.confirmLeaseRequest(ctx, projection, jobID); ok {
				return queue.CancelResult{Job: confirmed, Requested: true}, nil
			}
			return queue.CancelResult{}, classifyDatabaseError(ctx, "commit lease cancellation request", commitErr)
		}
		return queue.CancelResult{Job: job, Requested: true}, nil
	case cancellationWaiting:
		counters, counterErr := lockCancellationCounters(ctx, tx, projection.state == queue.QueueRetryWait)
		if counterErr != nil {
			return queue.CancelResult{}, counterErr
		}
		job, mutationErr := canceler.cancelWaiting(ctx, tx, projection, counters, jobID)
		if mutationErr != nil {
			return queue.CancelResult{}, mutationErr
		}
		if commitErr := tx.Commit(); commitErr != nil {
			if confirmed, ok := canceler.confirmWaitingCancellation(ctx, projection, jobID); ok {
				return queue.CancelResult{Job: confirmed}, nil
			}
			return queue.CancelResult{}, classifyDatabaseError(ctx, "commit waiting cancellation", commitErr)
		}
		return queue.CancelResult{Job: job}, nil
	default:
		return queue.CancelResult{}, fmt.Errorf("%w: unknown cancellation mode", queue.ErrSchemaIncompatible)
	}
}

type cancellationMode uint8

const (
	cancellationTerminal cancellationMode = iota + 1
	cancellationAlreadyRequested
	cancellationRequestLease
	cancellationWaiting
)

func validateCancellationProjection(projection failureProjection) (cancellationMode, error) {
	switch projection.state {
	case queue.QueueDone:
		if projection.owner.Valid || projection.expiresAt.Valid || projection.cancelRequestedAt.Valid ||
			(projection.jobStatus != domain.StatusSucceeded && projection.jobStatus != domain.StatusCanceled) {
			return 0, fmt.Errorf("%w: done cancellation projection is invalid", queue.ErrSchemaIncompatible)
		}
		return cancellationTerminal, nil
	case queue.QueueDead:
		if projection.owner.Valid || projection.expiresAt.Valid || projection.cancelRequestedAt.Valid || projection.jobStatus != domain.StatusFailed {
			return 0, fmt.Errorf("%w: dead cancellation projection is invalid", queue.ErrSchemaIncompatible)
		}
		return cancellationTerminal, nil
	case queue.QueueLeased:
		if projection.jobStatus != domain.StatusRunning || !projection.owner.Valid || strings.TrimSpace(projection.owner.String) == "" ||
			!projection.expiresAt.Valid || projection.generation == 0 || projection.attempt == 0 ||
			!projection.auditGeneration.Valid || projection.auditGeneration.Int64 != projection.generation ||
			!projection.auditOwner.Valid || projection.auditOwner.String != projection.owner.String ||
			projection.auditFinishedAt.Valid || projection.auditOutcome.Valid || projection.finalLeaseExpiresAt.Valid {
			return 0, fmt.Errorf("%w: leased cancellation projection is invalid", queue.ErrSchemaIncompatible)
		}
		if projection.cancelRequestedAt.Valid {
			return cancellationAlreadyRequested, nil
		}
		return cancellationRequestLease, nil
	case queue.QueueAvailable:
		if projection.jobStatus != domain.StatusQueued || projection.owner.Valid || projection.expiresAt.Valid || projection.cancelRequestedAt.Valid ||
			projection.attempt != 0 || projection.generation != 0 || projection.auditGeneration.Valid || projection.auditOwner.Valid ||
			projection.auditFinishedAt.Valid || projection.auditOutcome.Valid || projection.finalLeaseExpiresAt.Valid {
			return 0, fmt.Errorf("%w: available cancellation projection is invalid", queue.ErrSchemaIncompatible)
		}
	case queue.QueueRetryWait:
		if projection.jobStatus != domain.StatusQueued || projection.owner.Valid || projection.expiresAt.Valid || projection.cancelRequestedAt.Valid ||
			projection.attempt == 0 || projection.generation == 0 || !projection.auditGeneration.Valid || projection.auditGeneration.Int64 != projection.generation ||
			!projection.auditOwner.Valid || strings.TrimSpace(projection.auditOwner.String) == "" || !projection.auditFinishedAt.Valid ||
			(projection.auditOutcome.String != string(queue.FailureRetryable) && projection.auditOutcome.String != "expired") ||
			!projection.finalLeaseExpiresAt.Valid {
			return 0, fmt.Errorf("%w: retry cancellation projection is invalid", queue.ErrSchemaIncompatible)
		}
	default:
		return 0, fmt.Errorf("%w: unknown cancellation queue state", queue.ErrSchemaIncompatible)
	}
	if projection.eventCount == math.MaxInt64 {
		return 0, fmt.Errorf("%w: event sequence exhausted", queue.ErrSchemaIncompatible)
	}
	return cancellationWaiting, nil
}

func (canceler *Canceler) requestLeaseCancellation(ctx context.Context, tx *sql.Tx, projection failureProjection, jobID string) (domain.Job, error) {
	job, err := scanJob(ctx, tx.QueryRowContext(ctx, `
WITH requested_cancellation AS (
    UPDATE hecaton.queue_entries AS entries
    SET cancel_requested_at = $5, updated_at = $5
    WHERE entries.job_id = $1 AND entries.queue_state = 'leased'
      AND entries.lease_owner = $2 AND entries.lease_generation = $3
      AND entries.lease_expires_at = $4 AND entries.cancel_requested_at IS NULL
      AND entries.attempt = $6
      AND EXISTS (
        SELECT 1 FROM hecaton.jobs AS jobs
        JOIN hecaton.attempts AS attempts
          ON attempts.job_id = jobs.job_id AND attempts.attempt = $6
        WHERE jobs.job_id = entries.job_id AND jobs.status = 'running'
          AND attempts.lease_generation = $3 AND attempts.lease_owner = $2
          AND attempts.finished_at IS NULL AND attempts.outcome IS NULL
          AND attempts.final_lease_expires_at IS NULL
      )
    RETURNING entries.job_id
)
SELECT jobs.job_id, jobs.status, jobs.prompt, jobs.model, jobs.sandbox,
  jobs.idempotency_key, jobs.request_hash, jobs.created_at, jobs.started_at,
  jobs.finished_at, jobs.result, jobs.error, jobs.event_count
FROM hecaton.jobs AS jobs
JOIN requested_cancellation ON requested_cancellation.job_id = jobs.job_id
`, jobID, projection.owner.String, projection.generation, projection.expiresAt.Time, projection.backendNow, projection.attempt))
	if errors.Is(err, queue.ErrNotFound) {
		return domain.Job{}, fmt.Errorf("%w: lease cancellation mutation affected no rows", queue.ErrBackendUnavailable)
	}
	return job, err
}

func (canceler *Canceler) confirmLeaseRequest(ctx context.Context, projection failureProjection, jobID string) (domain.Job, bool) {
	job, err := scanJob(ctx, canceler.db.QueryRowContext(ctx, `
SELECT jobs.job_id, jobs.status, jobs.prompt, jobs.model, jobs.sandbox,
  jobs.idempotency_key, jobs.request_hash, jobs.created_at, jobs.started_at,
  jobs.finished_at, jobs.result, jobs.error, jobs.event_count
FROM hecaton.jobs AS jobs
JOIN hecaton.queue_entries AS entries ON entries.job_id = jobs.job_id
JOIN hecaton.attempts AS attempts
  ON attempts.job_id = entries.job_id AND attempts.attempt = entries.attempt
WHERE jobs.job_id = $1 AND jobs.status = 'running'
  AND entries.queue_state = 'leased' AND entries.lease_owner = $2
  AND entries.lease_generation = $3 AND entries.lease_expires_at = $4
  AND entries.cancel_requested_at = $5 AND entries.attempt = $6
  AND attempts.lease_generation = $3 AND attempts.lease_owner = $2
  AND attempts.finished_at IS NULL AND attempts.outcome IS NULL
  AND attempts.final_lease_expires_at IS NULL
`, jobID, projection.owner.String, projection.generation, projection.expiresAt.Time, projection.backendNow, projection.attempt))
	return job, err == nil
}

type cancellationCounters struct {
	waiting   int64
	leased    int64
	retryWait int64
	dead      int64
}

func lockCancellationCounters(ctx context.Context, tx *sql.Tx, retryWaiting bool) (cancellationCounters, error) {
	var counters cancellationCounters
	err := tx.QueryRowContext(ctx, `
SELECT waiting, leased, retry_wait, dead /* cancellation_counter */
FROM hecaton.queue_counters
WHERE queue_name = $1
FOR UPDATE
`, DefaultQueueName).Scan(&counters.waiting, &counters.leased, &counters.retryWait, &counters.dead)
	if errors.Is(err, sql.ErrNoRows) {
		return cancellationCounters{}, fmt.Errorf("%w: default queue counter is absent", queue.ErrSchemaIncompatible)
	}
	if err != nil {
		return cancellationCounters{}, classifyDatabaseError(ctx, "lock cancellation counters", err)
	}
	if counters.waiting <= 0 || counters.leased < 0 || counters.retryWait < 0 || counters.dead < 0 || (retryWaiting && counters.retryWait <= 0) {
		return cancellationCounters{}, fmt.Errorf("%w: invalid cancellation counters", queue.ErrSchemaIncompatible)
	}
	return counters, nil
}

func (canceler *Canceler) cancelWaiting(ctx context.Context, tx *sql.Tx, projection failureProjection, counters cancellationCounters, jobID string) (domain.Job, error) {
	retryDelta := int64(0)
	if projection.state == queue.QueueRetryWait {
		retryDelta = 1
	}
	nextSequence := projection.eventCount + 1
	job, err := scanJob(ctx, tx.QueryRowContext(ctx, `
WITH waiting_cancellation AS MATERIALIZED (
    SELECT entries.job_id
    FROM hecaton.queue_entries AS entries
    JOIN hecaton.jobs AS jobs ON jobs.job_id = entries.job_id
    WHERE entries.job_id = $1 AND entries.queue_state = $2
      AND entries.lease_owner IS NULL AND entries.lease_generation = $3
      AND entries.lease_expires_at IS NULL AND entries.cancel_requested_at IS NULL
      AND entries.attempt = $4 AND jobs.status = 'queued'
      AND jobs.started_at IS NULL AND jobs.finished_at IS NULL
      AND jobs.event_count = $5
), inserted_event AS (
    INSERT INTO hecaton.events (job_id, sequence, event_type, event_data,
      attempt, lease_generation, created_at)
    SELECT $1, $6, 'terminal', $7::jsonb,
      NULLIF($4, 0), NULLIF($3, 0), $8
    FROM waiting_cancellation
    RETURNING job_id
), canceled_job AS (
    UPDATE hecaton.jobs AS jobs
    SET status = 'canceled', finished_at = $8, result = '',
      error = $9, event_count = $6
    FROM inserted_event
    WHERE jobs.job_id = inserted_event.job_id AND jobs.status = 'queued'
      AND jobs.started_at IS NULL AND jobs.finished_at IS NULL
      AND jobs.event_count = $5
    RETURNING jobs.job_id, jobs.status, jobs.prompt, jobs.model, jobs.sandbox,
      jobs.idempotency_key, jobs.request_hash, jobs.created_at, jobs.started_at,
      jobs.finished_at, jobs.result, jobs.error, jobs.event_count
), canceled_entry AS (
    UPDATE hecaton.queue_entries AS entries
    SET queue_state = 'done', lease_owner = NULL, lease_expires_at = NULL,
      cancel_requested_at = NULL, last_failure_code = 'canceled', updated_at = $8
    FROM canceled_job
    WHERE entries.job_id = canceled_job.job_id AND entries.queue_state = $2
      AND entries.lease_owner IS NULL AND entries.lease_generation = $3
      AND entries.lease_expires_at IS NULL AND entries.cancel_requested_at IS NULL
      AND entries.attempt = $4
    RETURNING entries.job_id
), updated_counter AS (
    UPDATE hecaton.queue_counters AS counters
    SET waiting = counters.waiting - 1,
      retry_wait = counters.retry_wait - $10, updated_at = $8
    FROM canceled_entry
    WHERE counters.queue_name = $15 AND counters.waiting = $11
      AND counters.leased = $12 AND counters.retry_wait = $13
      AND counters.dead = $14 AND counters.waiting > 0
      AND counters.retry_wait >= $10
    RETURNING counters.queue_name
)
SELECT canceled_job.job_id, canceled_job.status, canceled_job.prompt,
  canceled_job.model, canceled_job.sandbox, canceled_job.idempotency_key,
  canceled_job.request_hash, canceled_job.created_at, canceled_job.started_at,
  canceled_job.finished_at, canceled_job.result, canceled_job.error,
  canceled_job.event_count
FROM canceled_job CROSS JOIN updated_counter
`, jobID, string(projection.state), projection.generation, projection.attempt,
		projection.eventCount, nextSequence, canceledTerminalData, projection.backendNow,
		queuedCancellationMessage, retryDelta, counters.waiting, counters.leased,
		counters.retryWait, counters.dead, DefaultQueueName))
	if errors.Is(err, queue.ErrNotFound) {
		return domain.Job{}, fmt.Errorf("%w: waiting cancellation mutation affected no rows", queue.ErrBackendUnavailable)
	}
	return job, err
}

func (canceler *Canceler) confirmWaitingCancellation(ctx context.Context, projection failureProjection, jobID string) (domain.Job, bool) {
	var job domain.Job
	var status string
	var idempotencyKey sql.NullString
	var startedAt, finishedAt sql.NullTime
	var eventCount, queueGeneration, queueAttempt, eventSequence int64
	var queueOwner sql.NullString
	var queueExpiresAt, cancelRequestedAt sql.NullTime
	var queueState, lastFailureCode, eventType string
	var eventDataMatches bool
	var eventAttempt, eventGeneration sql.NullInt64
	var eventCreatedAt time.Time
	err := canceler.db.QueryRowContext(ctx, `
SELECT jobs.job_id, jobs.status, jobs.prompt, jobs.model, jobs.sandbox,
  jobs.idempotency_key, jobs.request_hash, jobs.created_at, jobs.started_at,
  jobs.finished_at, jobs.result, jobs.error, jobs.event_count,
  entries.queue_state, entries.lease_owner, entries.lease_generation,
  entries.lease_expires_at, entries.cancel_requested_at, entries.attempt,
  entries.last_failure_code, events.sequence, events.event_type,
  events.event_data = $2::jsonb AS cancellation_data_matches,
  events.attempt, events.lease_generation, events.created_at
FROM hecaton.jobs AS jobs
JOIN hecaton.queue_entries AS entries ON entries.job_id = jobs.job_id
JOIN hecaton.events AS events
  ON events.job_id = jobs.job_id AND events.sequence = jobs.event_count
WHERE jobs.job_id = $1
`, jobID, canceledTerminalData).Scan(
		&job.ID, &status, &job.Prompt, &job.Model, &job.Sandbox,
		&idempotencyKey, &job.RequestHash, &job.CreatedAt, &startedAt,
		&finishedAt, &job.Result, &job.Error, &eventCount,
		&queueState, &queueOwner, &queueGeneration, &queueExpiresAt,
		&cancelRequestedAt, &queueAttempt, &lastFailureCode,
		&eventSequence, &eventType, &eventDataMatches, &eventAttempt,
		&eventGeneration, &eventCreatedAt,
	)
	if err != nil || eventCount <= 0 {
		return domain.Job{}, false
	}
	job.Status = domain.Status(status)
	job.IdempotencyKey = idempotencyKey.String
	job.CreatedAt = job.CreatedAt.UTC()
	if startedAt.Valid {
		value := startedAt.Time.UTC()
		job.StartedAt = &value
	}
	if finishedAt.Valid {
		value := finishedAt.Time.UTC()
		job.FinishedAt = &value
	}
	job.EventCount = uint64(eventCount)
	expectAudit := projection.attempt > 0
	validAudit := eventAttempt.Valid == expectAudit && eventGeneration.Valid == expectAudit
	if expectAudit {
		validAudit = validAudit && eventAttempt.Int64 == projection.attempt && eventGeneration.Int64 == projection.generation
	}
	valid := validJobProjection(job) && job.Status == domain.StatusCanceled && job.StartedAt == nil &&
		job.FinishedAt != nil && job.FinishedAt.Equal(projection.backendNow) && job.Result == "" && job.Error == queuedCancellationMessage &&
		eventCount == projection.eventCount+1 && queueState == string(queue.QueueDone) && !queueOwner.Valid &&
		queueGeneration == projection.generation && !queueExpiresAt.Valid && !cancelRequestedAt.Valid &&
		queueAttempt == projection.attempt && lastFailureCode == "canceled" && eventSequence == eventCount &&
		eventType == "terminal" && eventDataMatches && validAudit && eventCreatedAt.UTC().Equal(projection.backendNow)
	return job, valid
}

func readPostgresJob(ctx context.Context, queryer queryRower, jobID string) (domain.Job, error) {
	return scanJob(ctx, queryer.QueryRowContext(ctx, `
SELECT job_id, status, prompt, model, sandbox, idempotency_key, request_hash,
  created_at, started_at, finished_at, result, error, event_count
FROM hecaton.jobs
WHERE job_id = $1
`, jobID))
}
