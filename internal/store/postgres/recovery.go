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

const (
	expiredFailureCode         = "lease_expired"
	expiredRetryMessage        = "lease expired"
	expiredDeadMessage         = "lease expired; attempts exhausted"
	expiredCancelCode          = "lease_expired_cancel"
	expiredCancellationMessage = "canceled after lease expiry"
)

// Recoverer opportunistically reclaims bounded batches of expired leases.
// SKIP LOCKED lets every worker participate without electing a global reaper.
type Recoverer struct {
	db *sql.DB
}

func NewRecoverer(db *sql.DB) (*Recoverer, error) {
	if db == nil {
		return nil, errors.New("postgres recoverer requires a database handle")
	}
	return &Recoverer{db: db}, nil
}

func (recoverer *Recoverer) RecoverExpired(ctx context.Context, limit int) (queue.RecoverySummary, error) {
	if limit <= 0 || limit > maxClaimBatch {
		return queue.RecoverySummary{}, fmt.Errorf("recovery requires a limit between 1 and %d", maxClaimBatch)
	}
	if err := ctx.Err(); err != nil {
		return queue.RecoverySummary{}, err
	}

	tx, err := recoverer.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return queue.RecoverySummary{}, classifyDatabaseError(ctx, "begin expiry recovery", err)
	}
	defer func() { _ = tx.Rollback() }()

	candidates, err := selectRecoveryCandidates(ctx, tx, limit)
	if err != nil {
		return queue.RecoverySummary{}, err
	}
	if len(candidates) == 0 {
		return queue.RecoverySummary{}, nil
	}
	counters, err := lockFailureCounters(ctx, tx)
	if err != nil {
		return queue.RecoverySummary{}, err
	}
	if counters.leased < int64(len(candidates)) {
		return queue.RecoverySummary{}, fmt.Errorf("%w: recovery batch exceeds leased counter", queue.ErrSchemaIncompatible)
	}

	var summary queue.RecoverySummary
	expected := make([]recoveryOutcome, 0, len(candidates))
	for _, candidate := range candidates {
		switch {
		case candidate.projection.cancelRequestedAt.Valid:
			job, mutationErr := recoverer.terminal(ctx, tx, candidate, counters, domain.StatusCanceled,
				string(queue.FailureCanceled), expiredCancelCode, expiredCancellationMessage, canceledTerminalData, 0)
			if mutationErr != nil {
				return queue.RecoverySummary{}, mutationErr
			}
			if job.Status != domain.StatusCanceled {
				return queue.RecoverySummary{}, fmt.Errorf("%w: invalid recovered cancellation", queue.ErrSchemaIncompatible)
			}
			summary.Canceled++
			expected = append(expected, recoveryOutcome{candidate: candidate, outcome: queue.FailCanceled, code: expiredCancelCode, message: expiredCancellationMessage})
			counters.leased--
		case candidate.projection.attempt < candidate.projection.maxAttempts:
			job, mutationErr := recoverer.retry(ctx, tx, candidate, counters)
			if mutationErr != nil {
				return queue.RecoverySummary{}, mutationErr
			}
			if job.Status != domain.StatusQueued {
				return queue.RecoverySummary{}, fmt.Errorf("%w: invalid recovered retry", queue.ErrSchemaIncompatible)
			}
			summary.Retried++
			expected = append(expected, recoveryOutcome{candidate: candidate, outcome: queue.FailRetried, code: expiredFailureCode, message: expiredRetryMessage})
			counters.waiting++
			counters.leased--
			counters.retryWait++
		default:
			job, mutationErr := recoverer.terminal(ctx, tx, candidate, counters, domain.StatusFailed,
				string(queue.FailureRetryable), expiredFailureCode, expiredDeadMessage, failedTerminalData, 1)
			if mutationErr != nil {
				return queue.RecoverySummary{}, mutationErr
			}
			if job.Status != domain.StatusFailed {
				return queue.RecoverySummary{}, fmt.Errorf("%w: invalid recovered dead letter", queue.ErrSchemaIncompatible)
			}
			summary.Dead++
			expected = append(expected, recoveryOutcome{candidate: candidate, outcome: queue.FailDead, code: expiredFailureCode, message: expiredDeadMessage})
			counters.leased--
			counters.dead++
		}
	}

	if commitErr := tx.Commit(); commitErr != nil {
		if recoverer.confirmOutcomes(ctx, expected) {
			return summary, nil
		}
		return queue.RecoverySummary{}, classifyDatabaseError(ctx, "commit expiry recovery", commitErr)
	}
	return summary, nil
}

type recoveryCandidate struct {
	jobID      string
	projection failureProjection
	token      queue.LeaseToken
}

func selectRecoveryCandidates(ctx context.Context, tx *sql.Tx, limit int) ([]recoveryCandidate, error) {
	rows, err := tx.QueryContext(ctx, `
WITH recovery_clock AS MATERIALIZED (
    SELECT clock_timestamp() AS backend_now
)
SELECT entries.job_id, entries.queue_state, entries.lease_owner,
  entries.lease_generation, entries.lease_expires_at,
  entries.cancel_requested_at, entries.attempt, entries.max_attempts,
  attempts.lease_generation, attempts.lease_owner, attempts.finished_at,
  attempts.outcome, attempts.final_lease_expires_at, jobs.status,
  jobs.event_count, recovery_clock.backend_now
FROM hecaton.queue_entries AS entries
JOIN hecaton.jobs AS jobs ON jobs.job_id = entries.job_id
LEFT JOIN hecaton.attempts AS attempts
  ON attempts.job_id = entries.job_id AND attempts.attempt = entries.attempt
CROSS JOIN recovery_clock
WHERE entries.queue_state = 'leased'
  AND entries.lease_expires_at <= recovery_clock.backend_now
ORDER BY entries.lease_expires_at, entries.job_id
LIMIT $1
FOR UPDATE OF entries, jobs SKIP LOCKED
`, limit)
	if err != nil {
		return nil, classifyDatabaseError(ctx, "select expired leases", err)
	}
	defer rows.Close()

	candidates := make([]recoveryCandidate, 0)
	var batchNow time.Time
	for rows.Next() {
		var candidate recoveryCandidate
		var state, status string
		projection := &candidate.projection
		if err := rows.Scan(
			&candidate.jobID, &state, &projection.owner, &projection.generation,
			&projection.expiresAt, &projection.cancelRequestedAt, &projection.attempt,
			&projection.maxAttempts, &projection.auditGeneration, &projection.auditOwner,
			&projection.auditFinishedAt, &projection.auditOutcome,
			&projection.finalLeaseExpiresAt, &status, &projection.eventCount,
			&projection.backendNow,
		); err != nil {
			return nil, classifyDatabaseError(ctx, "scan expired lease", err)
		}
		projection.state = queue.QueueState(state)
		projection.jobStatus = domain.Status(status)
		projection.backendNow = projection.backendNow.UTC()
		for _, value := range []*sql.NullTime{&projection.expiresAt, &projection.cancelRequestedAt, &projection.auditFinishedAt, &projection.finalLeaseExpiresAt} {
			if value.Valid {
				value.Time = value.Time.UTC()
			}
		}
		if err := validateRecoveryCandidate(candidate); err != nil {
			return nil, err
		}
		if batchNow.IsZero() {
			batchNow = projection.backendNow
		} else if !batchNow.Equal(projection.backendNow) {
			return nil, fmt.Errorf("%w: recovery batch used multiple backend clocks", queue.ErrSchemaIncompatible)
		}
		candidate.token = queue.LeaseToken{
			JobID: candidate.jobID, Owner: projection.owner.String,
			Generation: uint64(projection.generation), ExpiresAt: projection.expiresAt.Time,
		}
		candidates = append(candidates, candidate)
	}
	if err := rows.Err(); err != nil {
		return nil, classifyDatabaseError(ctx, "iterate expired leases", err)
	}
	return candidates, nil
}

func validateRecoveryCandidate(candidate recoveryCandidate) error {
	projection := candidate.projection
	if strings.TrimSpace(candidate.jobID) == "" || projection.state != queue.QueueLeased || projection.jobStatus != domain.StatusRunning ||
		!projection.owner.Valid || strings.TrimSpace(projection.owner.String) == "" || !projection.expiresAt.Valid ||
		projection.generation <= 0 || projection.attempt <= 0 || projection.attempt > math.MaxInt32 ||
		projection.maxAttempts <= 0 || projection.maxAttempts > math.MaxInt32 || projection.attempt > projection.maxAttempts ||
		!projection.auditGeneration.Valid || projection.auditGeneration.Int64 != projection.generation ||
		!projection.auditOwner.Valid || projection.auditOwner.String != projection.owner.String || projection.auditFinishedAt.Valid ||
		projection.auditOutcome.Valid || projection.finalLeaseExpiresAt.Valid || projection.eventCount < 0 || projection.backendNow.IsZero() ||
		projection.expiresAt.Time.After(projection.backendNow) {
		return fmt.Errorf("%w: invalid expired lease projection", queue.ErrSchemaIncompatible)
	}
	return nil
}

func (recoverer *Recoverer) retry(ctx context.Context, tx *sql.Tx, candidate recoveryCandidate, counters failureCounters) (domain.Job, error) {
	p := candidate.projection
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
      AND entries.attempt < entries.max_attempts AND entries.lease_expires_at <= $5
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
    SET queue_state = 'retry_wait', available_at = $5, lease_owner = NULL,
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
    WHERE counters.queue_name = $14 AND counters.waiting = $10
      AND counters.leased = $11 AND counters.retry_wait = $12
      AND counters.dead = $13 AND counters.leased > 0
    RETURNING counters.queue_name
)
SELECT requeued_job.job_id, requeued_job.status, requeued_job.prompt,
  requeued_job.model, requeued_job.sandbox, requeued_job.idempotency_key,
  requeued_job.request_hash, requeued_job.created_at, requeued_job.started_at,
  requeued_job.finished_at, requeued_job.result, requeued_job.error,
  requeued_job.event_count
FROM requeued_job CROSS JOIN updated_counter
`, candidate.jobID, p.owner.String, p.generation, p.expiresAt.Time, p.backendNow,
		p.attempt, p.eventCount, expiredFailureCode, expiredRetryMessage,
		counters.waiting, counters.leased, counters.retryWait, counters.dead, DefaultQueueName))
	if errors.Is(err, queue.ErrNotFound) {
		return domain.Job{}, fmt.Errorf("%w: expired retry mutation affected no rows", queue.ErrBackendUnavailable)
	}
	return job, err
}

func (recoverer *Recoverer) terminal(ctx context.Context, tx *sql.Tx, candidate recoveryCandidate, counters failureCounters,
	status domain.Status, attemptOutcome, code, message, terminalData string, deadDelta int64) (domain.Job, error) {
	p := candidate.projection
	nextSequence := p.eventCount + 1
	if nextSequence <= 0 {
		return domain.Job{}, fmt.Errorf("%w: event sequence exhausted", queue.ErrSchemaIncompatible)
	}
	isCancellation := status == domain.StatusCanceled
	job, err := scanJob(ctx, tx.QueryRowContext(ctx, `
WITH terminal_lease AS MATERIALIZED (
    SELECT entries.job_id
    FROM hecaton.queue_entries AS entries
    JOIN hecaton.jobs AS jobs ON jobs.job_id = entries.job_id
    JOIN hecaton.attempts AS attempts ON attempts.job_id = entries.job_id AND attempts.attempt = $6
    WHERE entries.job_id = $1 AND jobs.status = 'running' AND jobs.event_count = $7
      AND entries.queue_state = 'leased' AND entries.lease_owner = $2
      AND entries.lease_generation = $3 AND entries.lease_expires_at = $4
      AND (($14::boolean AND entries.cancel_requested_at IS NOT NULL)
        OR (NOT $14::boolean AND entries.cancel_requested_at IS NULL))
      AND entries.attempt = $6 AND entries.lease_expires_at <= $5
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
      AND (($14::boolean AND entries.cancel_requested_at IS NOT NULL)
        OR (NOT $14::boolean AND entries.cancel_requested_at IS NULL))
      AND entries.attempt = $6
    RETURNING entries.job_id
), inserted_dead_letter AS (
    INSERT INTO hecaton.dead_letters (job_id, final_generation, attempts,
      failure_class, failure_code, failure_message, dead_at)
    SELECT job_id, $3, $6, 'retryable', $10, $13, $5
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
`, candidate.jobID, p.owner.String, p.generation, p.expiresAt.Time, p.backendNow,
		p.attempt, p.eventCount, nextSequence, attemptOutcome, code, string(status), terminalData,
		message, isCancellation, deadDelta, counters.waiting, counters.leased,
		counters.retryWait, counters.dead, DefaultQueueName))
	if errors.Is(err, queue.ErrNotFound) {
		return domain.Job{}, fmt.Errorf("%w: expired terminal mutation affected no rows", queue.ErrBackendUnavailable)
	}
	return job, err
}

type recoveryOutcome struct {
	candidate recoveryCandidate
	outcome   queue.FailOutcome
	code      string
	message   string
}

func (recoverer *Recoverer) confirmOutcomes(ctx context.Context, expected []recoveryOutcome) bool {
	failer := &Failer{db: recoverer.db}
	for _, item := range expected {
		p := item.candidate.projection
		switch item.outcome {
		case queue.FailRetried:
			job, ok := failer.confirmRetry(ctx, item.candidate.token, item.code, item.message,
				p.backendNow, p.backendNow, p.eventCount)
			if !ok || job.Status != domain.StatusQueued {
				return false
			}
		case queue.FailCanceled, queue.FailDead:
			evidence, err := readTerminalFailureEvidence(ctx, recoverer.db, item.candidate.token)
			if err != nil || evidence.outcome != item.outcome || evidence.code != item.code || evidence.job.Error != item.message ||
				!evidence.finishedAt.Equal(p.backendNow) || evidence.job.EventCount != uint64(p.eventCount+1) {
				return false
			}
		default:
			return false
		}
	}
	return true
}
