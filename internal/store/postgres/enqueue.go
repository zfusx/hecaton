package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
	queue "github.com/zfusx/hecaton/internal/store"
)

// Enqueuer owns the atomic PostgreSQL admission transaction. It is kept
// separate from Reader until every mutating QueueStore operation is complete.
type Enqueuer struct {
	db *sql.DB
}

func NewEnqueuer(db *sql.DB) (*Enqueuer, error) {
	if db == nil {
		return nil, errors.New("postgres enqueuer requires a database handle")
	}
	return &Enqueuer{db: db}, nil
}

func (enqueuer *Enqueuer) Enqueue(ctx context.Context, request queue.EnqueueRequest, admission queue.Admission) (domain.Job, bool, error) {
	if request.Job.ID == "" || request.Job.Status != domain.StatusQueued {
		return domain.Job{}, false, errors.New("enqueue requires a queued job with an id")
	}
	if request.MaxAttempts == 0 {
		return domain.Job{}, false, errors.New("enqueue requires positive max attempts")
	}
	if admission.WaitingCapacity <= 0 {
		return domain.Job{}, false, errors.New("enqueue requires positive waiting capacity")
	}
	if err := ctx.Err(); err != nil {
		return domain.Job{}, false, err
	}

	tx, err := enqueuer.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return domain.Job{}, false, classifyDatabaseError(ctx, "begin enqueue", err)
	}
	defer func() { _ = tx.Rollback() }()

	var waiting int64
	var backendNow time.Time
	err = tx.QueryRowContext(ctx, `
SELECT waiting, clock_timestamp()
FROM hecaton.queue_counters
WHERE queue_name = $1
FOR UPDATE
`, DefaultQueueName).Scan(&waiting, &backendNow)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Job{}, false, fmt.Errorf("%w: default queue counter is absent", queue.ErrSchemaIncompatible)
	}
	if err != nil {
		return domain.Job{}, false, classifyDatabaseError(ctx, "lock queue counter", err)
	}
	if waiting < 0 || backendNow.IsZero() {
		return domain.Job{}, false, fmt.Errorf("%w: invalid queue counter projection", queue.ErrSchemaIncompatible)
	}
	backendNow = backendNow.UTC()

	if request.Job.IdempotencyKey != "" {
		existing, found, err := findIdempotentJob(ctx, tx, request.Job.IdempotencyKey)
		if err != nil {
			return domain.Job{}, false, err
		}
		if found {
			if existing.RequestHash != request.Job.RequestHash {
				return domain.Job{}, false, queue.ErrIdempotencyConflict
			}
			return existing, false, nil
		}
	}

	if waiting >= int64(admission.WaitingCapacity) {
		return domain.Job{}, false, queue.ErrQueueFull
	}

	job := request.Job
	job.CreatedAt = backendNow
	job.StartedAt = nil
	job.FinishedAt = nil
	job.Result = ""
	job.Error = ""
	job.EventCount = 0

	idempotencyKey := any(nil)
	if job.IdempotencyKey != "" {
		idempotencyKey = job.IdempotencyKey
	}
	result, err := tx.ExecContext(ctx, `
INSERT INTO hecaton.jobs (
    job_id, status, prompt, model, sandbox, idempotency_key, request_hash,
    created_at, started_at, finished_at, result, error, event_count
) VALUES (
    $1, $2, $3, $4, $5, $6, $7,
    $8, NULL, NULL, '', '', 0
)
ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
`, job.ID, string(job.Status), job.Prompt, job.Model, job.Sandbox, idempotencyKey, job.RequestHash, backendNow)
	if err != nil {
		return domain.Job{}, false, classifyDatabaseError(ctx, "insert job", err)
	}
	inserted, err := exactlyOneRow(result)
	if err != nil {
		return domain.Job{}, false, classifyDatabaseError(ctx, "inspect job insert result", err)
	}
	if !inserted {
		if job.IdempotencyKey == "" {
			return domain.Job{}, false, fmt.Errorf("%w: job insert affected no rows", queue.ErrBackendUnavailable)
		}
		existing, found, err := findIdempotentJob(ctx, tx, job.IdempotencyKey)
		if err != nil {
			return domain.Job{}, false, err
		}
		if !found {
			return domain.Job{}, false, fmt.Errorf("%w: idempotency conflict could not be resolved", queue.ErrBackendUnavailable)
		}
		if existing.RequestHash != job.RequestHash {
			return domain.Job{}, false, queue.ErrIdempotencyConflict
		}
		return existing, false, nil
	}

	result, err = tx.ExecContext(ctx, `
INSERT INTO hecaton.queue_entries (
    job_id, queue_state, available_at, attempt, max_attempts,
    lease_owner, lease_generation, lease_expires_at, cancel_requested_at,
    last_failure_code, created_at, updated_at
) VALUES (
    $1, 'available', $2, 0, $3,
    NULL, 0, NULL, NULL,
    '', $2, $2
)
`, job.ID, backendNow, int64(request.MaxAttempts))
	if err != nil {
		return domain.Job{}, false, classifyDatabaseError(ctx, "insert queue entry", err)
	}
	if inserted, err := exactlyOneRow(result); err != nil || !inserted {
		if err == nil {
			err = errors.New("affected no rows")
		}
		return domain.Job{}, false, classifyDatabaseError(ctx, "inspect queue entry insert result", err)
	}

	result, err = tx.ExecContext(ctx, `
UPDATE hecaton.queue_counters
SET waiting = waiting + 1, updated_at = $2
WHERE queue_name = $1 AND waiting = $3
`, DefaultQueueName, backendNow, waiting)
	if err != nil {
		return domain.Job{}, false, classifyDatabaseError(ctx, "increment queue counter", err)
	}
	if updated, err := exactlyOneRow(result); err != nil || !updated {
		if err == nil {
			err = errors.New("affected no rows")
		}
		return domain.Job{}, false, classifyDatabaseError(ctx, "inspect queue counter update result", err)
	}

	if err := tx.Commit(); err != nil {
		stored, readErr := (&Reader{db: enqueuer.db}).Get(ctx, job.ID)
		if readErr == nil && stored.RequestHash == job.RequestHash {
			return stored, true, nil
		}
		return domain.Job{}, false, classifyDatabaseError(ctx, "commit enqueue", err)
	}
	return job, true, nil
}

type queryRower interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func findIdempotentJob(ctx context.Context, queryer queryRower, key string) (domain.Job, bool, error) {
	job, err := scanJob(ctx, queryer.QueryRowContext(ctx, `
SELECT
    job_id, status, prompt, model, sandbox, idempotency_key, request_hash,
    created_at, started_at, finished_at, result, error, event_count
FROM hecaton.jobs
WHERE idempotency_key = $1
`, key))
	if errors.Is(err, queue.ErrNotFound) {
		return domain.Job{}, false, nil
	}
	if err != nil {
		return domain.Job{}, false, err
	}
	return job, true, nil
}

func exactlyOneRow(result sql.Result) (bool, error) {
	rows, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	switch rows {
	case 0:
		return false, nil
	case 1:
		return true, nil
	default:
		return false, fmt.Errorf("affected %d rows", rows)
	}
}
