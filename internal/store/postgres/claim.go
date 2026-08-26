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

const maxClaimBatch = 1024

// Claimer owns the PostgreSQL lease-acquisition transaction. Rows are selected
// deterministically, while SKIP LOCKED lets multiple worker replicas claim
// disjoint batches without serializing on a global dispatcher.
type Claimer struct {
	db *sql.DB
}

func NewClaimer(db *sql.DB) (*Claimer, error) {
	if db == nil {
		return nil, errors.New("postgres claimer requires a database handle")
	}
	return &Claimer{db: db}, nil
}

func (claimer *Claimer) Claim(ctx context.Context, owner string, freeSlots int, leaseDuration time.Duration) ([]queue.Claim, error) {
	if strings.TrimSpace(owner) == "" || freeSlots <= 0 || freeSlots > maxClaimBatch || leaseDuration <= 0 {
		return nil, fmt.Errorf("claim requires owner, 1-%d free slots, and positive lease duration", maxClaimBatch)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	leaseMicroseconds := leaseDuration / time.Microsecond
	if leaseDuration%time.Microsecond != 0 {
		leaseMicroseconds++
	}
	if leaseMicroseconds <= 0 {
		return nil, errors.New("claim lease duration is outside the supported range")
	}

	tx, err := claimer.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, classifyDatabaseError(ctx, "begin claim", err)
	}
	defer func() { _ = tx.Rollback() }()

	candidates, err := selectClaimCandidates(ctx, tx, freeSlots, int64(leaseMicroseconds))
	if err != nil {
		return nil, err
	}
	if len(candidates) == 0 {
		return []queue.Claim{}, nil
	}

	claims := make([]queue.Claim, 0, len(candidates))
	retryWaiting := 0
	for _, candidate := range candidates {
		if candidate.state == queue.QueueRetryWait {
			retryWaiting++
		}

		result, err := tx.ExecContext(ctx, `
UPDATE hecaton.queue_entries
SET
    queue_state = 'leased',
    attempt = $6,
    lease_owner = $7,
    lease_generation = $8,
    lease_expires_at = $9,
    updated_at = $5
WHERE
    job_id = $1
    AND queue_state = $2
    AND attempt = $3
    AND lease_generation = $4
    AND available_at <= $5
    AND cancel_requested_at IS NULL
`, candidate.jobID, string(candidate.state), candidate.attempt, candidate.generation,
			candidate.backendNow, candidate.nextAttempt, owner, candidate.nextGeneration, candidate.leaseExpiresAt)
		if err != nil {
			return nil, classifyDatabaseError(ctx, "acquire queue lease", err)
		}
		if updated, rowErr := exactlyOneRow(result); rowErr != nil || !updated {
			if rowErr == nil {
				rowErr = errors.New("affected no rows")
			}
			return nil, classifyDatabaseError(ctx, "inspect queue lease result", rowErr)
		}

		job, err := scanJob(ctx, tx.QueryRowContext(ctx, `
UPDATE hecaton.jobs
SET
    status = 'running',
    started_at = COALESCE(started_at, $2),
    finished_at = NULL,
    error = ''
WHERE job_id = $1 AND status = 'queued'
RETURNING
    job_id, status, prompt, model, sandbox, idempotency_key, request_hash,
    created_at, started_at, finished_at, result, error, event_count
`, candidate.jobID, candidate.backendNow))
		if errors.Is(err, queue.ErrNotFound) {
			return nil, fmt.Errorf("%w: claim job is absent or not queued", queue.ErrSchemaIncompatible)
		}
		if err != nil {
			return nil, err
		}
		if job.ID != candidate.jobID || job.Status != domain.StatusRunning {
			return nil, fmt.Errorf("%w: invalid claimed job projection", queue.ErrSchemaIncompatible)
		}

		result, err = tx.ExecContext(ctx, `
INSERT INTO hecaton.attempts (
    job_id, attempt, lease_generation, lease_owner,
    claimed_at, initial_lease_expires_at, finished_at, outcome, failure_code
) VALUES (
    $1, $2, $3, $4,
    $5, $6, NULL, NULL, ''
)
`, candidate.jobID, candidate.nextAttempt, candidate.nextGeneration, owner,
			candidate.backendNow, candidate.leaseExpiresAt)
		if err != nil {
			return nil, classifyDatabaseError(ctx, "insert attempt audit", err)
		}
		if inserted, rowErr := exactlyOneRow(result); rowErr != nil || !inserted {
			if rowErr == nil {
				rowErr = errors.New("affected no rows")
			}
			return nil, classifyDatabaseError(ctx, "inspect attempt audit result", rowErr)
		}

		claims = append(claims, queue.Claim{
			Job: job,
			Token: queue.LeaseToken{
				JobID:      candidate.jobID,
				Owner:      owner,
				Generation: uint64(candidate.nextGeneration),
				ExpiresAt:  candidate.leaseExpiresAt,
			},
			Attempt: uint32(candidate.nextAttempt),
		})
	}

	result, err := tx.ExecContext(ctx, `
UPDATE hecaton.queue_counters
SET
    waiting = waiting - $2,
    leased = leased + $2,
    retry_wait = retry_wait - $3,
    updated_at = $4
WHERE
    queue_name = $1
    AND waiting >= $2
    AND retry_wait >= $3
`, DefaultQueueName, int64(len(claims)), int64(retryWaiting), candidates[0].backendNow)
	if err != nil {
		return nil, classifyDatabaseError(ctx, "update claim counters", err)
	}
	if updated, rowErr := exactlyOneRow(result); rowErr != nil || !updated {
		if rowErr == nil {
			rowErr = errors.New("affected no rows")
		}
		return nil, classifyDatabaseError(ctx, "inspect claim counter result", rowErr)
	}

	if err := tx.Commit(); err != nil {
		if claimer.confirmCommittedClaims(ctx, claims) {
			return claims, nil
		}
		return nil, classifyDatabaseError(ctx, "commit claim", err)
	}
	return claims, nil
}

type claimCandidate struct {
	jobID          string
	state          queue.QueueState
	attempt        int64
	generation     int64
	nextAttempt    int64
	nextGeneration int64
	backendNow     time.Time
	leaseExpiresAt time.Time
}

func selectClaimCandidates(ctx context.Context, tx *sql.Tx, freeSlots int, leaseMicroseconds int64) ([]claimCandidate, error) {
	rows, err := tx.QueryContext(ctx, `
WITH operation_clock AS MATERIALIZED (
    SELECT clock_timestamp() AS backend_now
), eligible AS (
    SELECT
        entries.job_id,
        entries.queue_state,
        entries.attempt,
        entries.lease_generation,
        entries.available_at,
        entries.created_at,
        clock.backend_now
    FROM hecaton.queue_entries AS entries
    CROSS JOIN operation_clock AS clock
    WHERE
        entries.queue_state IN ('available', 'retry_wait')
        AND entries.available_at <= clock.backend_now
        AND entries.attempt < entries.max_attempts
        AND entries.cancel_requested_at IS NULL
    ORDER BY entries.available_at, entries.created_at, entries.job_id
    LIMIT $1
    FOR UPDATE OF entries SKIP LOCKED
)
SELECT
    backend_now,
    backend_now + ($2::bigint * interval '1 microsecond') AS lease_expires_at,
    job_id,
    queue_state,
    attempt,
    lease_generation
FROM eligible
ORDER BY available_at, created_at, job_id
`, int64(freeSlots), leaseMicroseconds)
	if err != nil {
		return nil, classifyDatabaseError(ctx, "select claim candidates", err)
	}

	candidates := make([]claimCandidate, 0, freeSlots)
	for rows.Next() {
		var candidate claimCandidate
		var state string
		if err := rows.Scan(
			&candidate.backendNow,
			&candidate.leaseExpiresAt,
			&candidate.jobID,
			&state,
			&candidate.attempt,
			&candidate.generation,
		); err != nil {
			_ = rows.Close()
			return nil, classifyDatabaseError(ctx, "scan claim candidate", err)
		}
		candidate.state = queue.QueueState(state)
		if candidate.jobID == "" ||
			(candidate.state != queue.QueueAvailable && candidate.state != queue.QueueRetryWait) ||
			candidate.attempt < 0 || candidate.attempt >= math.MaxInt32 ||
			candidate.generation < 0 || candidate.generation == math.MaxInt64 ||
			candidate.backendNow.IsZero() || !candidate.leaseExpiresAt.After(candidate.backendNow) {
			_ = rows.Close()
			return nil, fmt.Errorf("%w: invalid claim candidate projection", queue.ErrSchemaIncompatible)
		}
		candidate.backendNow = candidate.backendNow.UTC()
		candidate.leaseExpiresAt = candidate.leaseExpiresAt.UTC()
		candidate.nextAttempt = candidate.attempt + 1
		candidate.nextGeneration = candidate.generation + 1
		candidates = append(candidates, candidate)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, classifyDatabaseError(ctx, "iterate claim candidates", err)
	}
	if err := rows.Close(); err != nil {
		return nil, classifyDatabaseError(ctx, "close claim candidates", err)
	}
	if len(candidates) > 1 {
		backendNow := candidates[0].backendNow
		leaseExpiresAt := candidates[0].leaseExpiresAt
		for _, candidate := range candidates[1:] {
			if !candidate.backendNow.Equal(backendNow) || !candidate.leaseExpiresAt.Equal(leaseExpiresAt) {
				return nil, fmt.Errorf("%w: claim batch used inconsistent backend clocks", queue.ErrSchemaIncompatible)
			}
		}
	}
	return candidates, nil
}

func (claimer *Claimer) confirmCommittedClaims(ctx context.Context, claims []queue.Claim) bool {
	for _, claim := range claims {
		var state, owner string
		var generation, attempt int64
		var expiresAt time.Time
		err := claimer.db.QueryRowContext(ctx, `
SELECT queue_state, lease_owner, lease_generation, lease_expires_at, attempt
FROM hecaton.queue_entries
WHERE job_id = $1
`, claim.Job.ID).Scan(&state, &owner, &generation, &expiresAt, &attempt)
		if err != nil ||
			state != string(queue.QueueLeased) ||
			owner != claim.Token.Owner ||
			generation < 0 || uint64(generation) != claim.Token.Generation ||
			attempt < 0 || uint32(attempt) != claim.Attempt ||
			!expiresAt.UTC().Equal(claim.Token.ExpiresAt) {
			return false
		}
	}
	return true
}
