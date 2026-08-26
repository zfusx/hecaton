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

// Heartbeater renews one current PostgreSQL lease without changing its
// generation or attempt. A zero-row conditional update is resolved inside the
// same transaction to a stable cancellation, terminal, or lease-lost outcome.
type Heartbeater struct {
	db *sql.DB
}

func NewHeartbeater(db *sql.DB) (*Heartbeater, error) {
	if db == nil {
		return nil, errors.New("postgres heartbeater requires a database handle")
	}
	return &Heartbeater{db: db}, nil
}

func (heartbeater *Heartbeater) Heartbeat(ctx context.Context, token queue.LeaseToken, leaseDuration time.Duration) (queue.LeaseToken, error) {
	if token.JobID == "" || strings.TrimSpace(token.Owner) == "" || token.Generation == 0 || token.Generation > math.MaxInt64 || token.ExpiresAt.IsZero() {
		return queue.LeaseToken{}, errors.New("heartbeat requires a complete supported lease token")
	}
	if leaseDuration <= 0 {
		return queue.LeaseToken{}, errors.New("heartbeat requires positive lease duration")
	}
	if err := ctx.Err(); err != nil {
		return queue.LeaseToken{}, err
	}
	leaseMicroseconds := leaseDuration / time.Microsecond
	if leaseDuration%time.Microsecond != 0 {
		leaseMicroseconds++
	}
	if leaseMicroseconds <= 0 {
		return queue.LeaseToken{}, errors.New("heartbeat lease duration is outside the supported range")
	}

	tx, err := heartbeater.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return queue.LeaseToken{}, classifyDatabaseError(ctx, "begin heartbeat", err)
	}
	defer func() { _ = tx.Rollback() }()

	var backendNow, renewedExpiresAt time.Time
	err = tx.QueryRowContext(ctx, `
WITH operation_clock AS MATERIALIZED (
    SELECT clock_timestamp() AS backend_now
)
SELECT
    backend_now,
    backend_now + ($1::bigint * interval '1 microsecond') AS renewed_expires_at
FROM operation_clock
`, int64(leaseMicroseconds)).Scan(&backendNow, &renewedExpiresAt)
	if err != nil {
		return queue.LeaseToken{}, classifyDatabaseError(ctx, "sample heartbeat clock", err)
	}
	backendNow = backendNow.UTC()
	renewedExpiresAt = renewedExpiresAt.UTC()
	if backendNow.IsZero() || !renewedExpiresAt.After(backendNow) {
		return queue.LeaseToken{}, fmt.Errorf("%w: invalid heartbeat clock projection", queue.ErrSchemaIncompatible)
	}

	result, err := tx.ExecContext(ctx, `
UPDATE hecaton.queue_entries AS entries
SET
    lease_expires_at = $5,
    updated_at = $6
FROM hecaton.jobs AS jobs
WHERE
    entries.job_id = $1
    AND jobs.job_id = entries.job_id
    AND jobs.status = 'running'
    AND entries.lease_owner = $2
    AND entries.lease_generation = $3
    AND entries.lease_expires_at = $4
    AND entries.queue_state = 'leased'
    AND entries.cancel_requested_at IS NULL
    AND entries.lease_expires_at > $6
`, token.JobID, token.Owner, int64(token.Generation), token.ExpiresAt.UTC(), renewedExpiresAt, backendNow)
	if err != nil {
		return queue.LeaseToken{}, classifyDatabaseError(ctx, "renew lease", err)
	}
	updated, rowErr := exactlyOneRow(result)
	if rowErr != nil {
		return queue.LeaseToken{}, classifyDatabaseError(ctx, "inspect lease renewal result", rowErr)
	}
	if !updated {
		return queue.LeaseToken{}, resolveLeaseMiss(ctx, tx, token)
	}

	renewed := token
	renewed.ExpiresAt = renewedExpiresAt
	if err := tx.Commit(); err != nil {
		if heartbeater.confirmCommittedHeartbeat(ctx, renewed) {
			return renewed, nil
		}
		return queue.LeaseToken{}, classifyDatabaseError(ctx, "commit heartbeat", err)
	}
	return renewed, nil
}

type leaseSnapshot struct {
	state             queue.QueueState
	owner             sql.NullString
	generation        int64
	expiresAt         sql.NullTime
	cancelRequestedAt sql.NullTime
	jobStatus         domain.Status
}

func resolveLeaseMiss(ctx context.Context, tx *sql.Tx, token queue.LeaseToken) error {
	snapshot, err := scanLeaseSnapshot(ctx, tx.QueryRowContext(ctx, `
SELECT
    entries.queue_state,
    entries.lease_owner,
    entries.lease_generation,
    entries.lease_expires_at,
    entries.cancel_requested_at,
    jobs.status
FROM hecaton.queue_entries AS entries
JOIN hecaton.jobs AS jobs ON jobs.job_id = entries.job_id
WHERE entries.job_id = $1
FOR UPDATE OF entries
`, token.JobID))
	if errors.Is(err, queue.ErrNotFound) {
		return queue.ErrLeaseLost
	}
	if err != nil {
		return err
	}

	switch snapshot.state {
	case queue.QueueDone:
		if snapshot.owner.Valid || snapshot.expiresAt.Valid ||
			(snapshot.jobStatus != domain.StatusSucceeded && snapshot.jobStatus != domain.StatusCanceled) {
			return fmt.Errorf("%w: done queue entry has nonterminal job", queue.ErrSchemaIncompatible)
		}
		return queue.ErrTerminal
	case queue.QueueDead:
		if snapshot.owner.Valid || snapshot.expiresAt.Valid || snapshot.jobStatus != domain.StatusFailed {
			return fmt.Errorf("%w: dead queue entry has nonfailed job", queue.ErrSchemaIncompatible)
		}
		return queue.ErrTerminal
	case queue.QueueAvailable, queue.QueueRetryWait:
		if snapshot.jobStatus != domain.StatusQueued || snapshot.owner.Valid || snapshot.expiresAt.Valid {
			return fmt.Errorf("%w: waiting queue entry has invalid projection", queue.ErrSchemaIncompatible)
		}
		return queue.ErrLeaseLost
	case queue.QueueLeased:
		if snapshot.jobStatus != domain.StatusRunning || !snapshot.owner.Valid || !snapshot.expiresAt.Valid {
			return fmt.Errorf("%w: leased queue entry has invalid projection", queue.ErrSchemaIncompatible)
		}
	default:
		return fmt.Errorf("%w: unknown queue state", queue.ErrSchemaIncompatible)
	}

	if snapshot.owner.String == token.Owner &&
		uint64(snapshot.generation) == token.Generation &&
		snapshot.expiresAt.Time.UTC().Equal(token.ExpiresAt) &&
		snapshot.cancelRequestedAt.Valid {
		return queue.ErrCancelRequested
	}
	return queue.ErrLeaseLost
}

func scanLeaseSnapshot(ctx context.Context, row rowScanner) (leaseSnapshot, error) {
	var snapshot leaseSnapshot
	var state, status string
	err := row.Scan(
		&state,
		&snapshot.owner,
		&snapshot.generation,
		&snapshot.expiresAt,
		&snapshot.cancelRequestedAt,
		&status,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return leaseSnapshot{}, queue.ErrNotFound
	}
	if err != nil {
		return leaseSnapshot{}, classifyDatabaseError(ctx, "read lease state", err)
	}
	if snapshot.generation < 0 {
		return leaseSnapshot{}, fmt.Errorf("%w: negative lease generation", queue.ErrSchemaIncompatible)
	}
	snapshot.state = queue.QueueState(state)
	snapshot.jobStatus = domain.Status(status)
	if snapshot.expiresAt.Valid {
		snapshot.expiresAt.Time = snapshot.expiresAt.Time.UTC()
	}
	if snapshot.cancelRequestedAt.Valid {
		snapshot.cancelRequestedAt.Time = snapshot.cancelRequestedAt.Time.UTC()
	}
	return snapshot, nil
}

func (heartbeater *Heartbeater) confirmCommittedHeartbeat(ctx context.Context, renewed queue.LeaseToken) bool {
	snapshot, err := scanLeaseSnapshot(ctx, heartbeater.db.QueryRowContext(ctx, `
SELECT
    entries.queue_state,
    entries.lease_owner,
    entries.lease_generation,
    entries.lease_expires_at,
    entries.cancel_requested_at,
    jobs.status
FROM hecaton.queue_entries AS entries
JOIN hecaton.jobs AS jobs ON jobs.job_id = entries.job_id
WHERE entries.job_id = $1
`, renewed.JobID))
	return err == nil &&
		snapshot.state == queue.QueueLeased &&
		snapshot.jobStatus == domain.StatusRunning &&
		snapshot.owner.Valid && snapshot.owner.String == renewed.Owner &&
		uint64(snapshot.generation) == renewed.Generation &&
		snapshot.expiresAt.Valid && snapshot.expiresAt.Time.Equal(renewed.ExpiresAt) &&
		!snapshot.cancelRequestedAt.Valid
}
