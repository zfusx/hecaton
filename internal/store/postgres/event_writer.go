package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/zfusx/hecaton/internal/domain"
	queue "github.com/zfusx/hecaton/internal/store"
)

// EventWriter atomically validates one current lease, allocates the next
// per-job sequence, persists the event audit, and advances the public event
// count. It never holds a transaction open while Codex is running.
type EventWriter struct {
	db *sql.DB
}

func NewEventWriter(db *sql.DB) (*EventWriter, error) {
	if db == nil {
		return nil, errors.New("postgres event writer requires a database handle")
	}
	return &EventWriter{db: db}, nil
}

func (writer *EventWriter) AppendEvent(ctx context.Context, token queue.LeaseToken, input queue.EventInput) (domain.Event, error) {
	if token.JobID == "" || strings.TrimSpace(token.Owner) == "" || token.Generation == 0 || token.Generation > math.MaxInt64 || token.ExpiresAt.IsZero() {
		return domain.Event{}, errors.New("append event requires a complete supported lease token")
	}
	if len(input.Type) == 0 || len(input.Type) > 64 || !utf8.ValidString(input.Type) {
		return domain.Event{}, errors.New("event type must be valid UTF-8 between 1 and 64 bytes")
	}
	if !json.Valid(input.Data) {
		return domain.Event{}, errors.New("event data must be valid JSON")
	}
	if err := ctx.Err(); err != nil {
		return domain.Event{}, err
	}
	data := append(json.RawMessage(nil), input.Data...)

	tx, err := writer.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return domain.Event{}, classifyDatabaseError(ctx, "begin event append", err)
	}
	defer func() { _ = tx.Rollback() }()

	projection, err := scanEventLease(ctx, tx.QueryRowContext(ctx, `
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
		return domain.Event{}, queue.ErrLeaseLost
	}
	if err != nil {
		return domain.Event{}, err
	}
	if err := projection.validate(token); err != nil {
		return domain.Event{}, err
	}

	sequence := projection.eventCount + 1
	event := domain.Event{
		Seq:   uint64(sequence),
		JobID: token.JobID,
		Type:  input.Type,
		At:    projection.backendNow,
		Data:  data,
	}
	result, err := tx.ExecContext(ctx, `
INSERT INTO hecaton.events (
    job_id, sequence, event_type, event_data,
    attempt, lease_generation, created_at
) SELECT
    $1, $2, $3, $4::jsonb,
    $5, $6, $7
WHERE EXISTS (
    SELECT 1
    FROM hecaton.queue_entries AS entries
    JOIN hecaton.jobs AS jobs ON jobs.job_id = entries.job_id
    JOIN hecaton.attempts AS attempts
        ON attempts.job_id = entries.job_id
        AND attempts.attempt = $5
        AND attempts.lease_generation = $6
    WHERE
        entries.job_id = $1
        AND jobs.status = 'running'
        AND entries.queue_state = 'leased'
        AND entries.lease_owner = $8
        AND entries.lease_generation = $6
        AND entries.lease_expires_at = $9
        AND attempts.lease_owner = $8
        AND attempts.finished_at IS NULL
        AND attempts.outcome IS NULL
        AND entries.cancel_requested_at IS NULL
        AND entries.lease_expires_at > $7
)
`, event.JobID, sequence, event.Type, string(event.Data), projection.attempt, projection.generation, event.At, token.Owner, token.ExpiresAt.UTC())
	if err != nil {
		return domain.Event{}, classifyDatabaseError(ctx, "insert event", err)
	}
	if inserted, rowErr := exactlyOneRow(result); rowErr != nil || !inserted {
		if rowErr == nil {
			rowErr = errors.New("affected no rows")
		}
		return domain.Event{}, classifyDatabaseError(ctx, "inspect event insert result", rowErr)
	}

	result, err = tx.ExecContext(ctx, `
UPDATE hecaton.jobs
SET event_count = $2
WHERE
    job_id = $1
    AND status = 'running'
    AND event_count = $3
    AND EXISTS (
        SELECT 1
        FROM hecaton.queue_entries AS entries
        JOIN hecaton.attempts AS attempts
            ON attempts.job_id = entries.job_id
            AND attempts.attempt = $8
            AND attempts.lease_generation = $5
        WHERE
            entries.job_id = $1
            AND entries.queue_state = 'leased'
            AND entries.lease_owner = $4
            AND entries.lease_generation = $5
            AND entries.lease_expires_at = $6
            AND attempts.lease_owner = $4
            AND attempts.finished_at IS NULL
            AND attempts.outcome IS NULL
            AND entries.cancel_requested_at IS NULL
            AND entries.lease_expires_at > $7
    )
`, event.JobID, sequence, projection.eventCount, token.Owner, int64(token.Generation), token.ExpiresAt.UTC(), event.At, projection.attempt)
	if err != nil {
		return domain.Event{}, classifyDatabaseError(ctx, "advance event count", err)
	}
	if updated, rowErr := exactlyOneRow(result); rowErr != nil || !updated {
		if rowErr == nil {
			rowErr = errors.New("affected no rows")
		}
		return domain.Event{}, classifyDatabaseError(ctx, "inspect event counter result", rowErr)
	}

	if err := tx.Commit(); err != nil {
		if writer.confirmCommittedEvent(ctx, event, token, projection.attempt) {
			return event, nil
		}
		return domain.Event{}, classifyDatabaseError(ctx, "commit event append", err)
	}
	return event, nil
}

type eventLeaseProjection struct {
	state             queue.QueueState
	owner             sql.NullString
	generation        int64
	expiresAt         sql.NullTime
	cancelRequestedAt sql.NullTime
	attempt           int64
	auditGeneration   sql.NullInt64
	auditOwner        sql.NullString
	auditFinishedAt   sql.NullTime
	auditOutcome      sql.NullString
	jobStatus         domain.Status
	eventCount        int64
	backendNow        time.Time
}

func scanEventLease(ctx context.Context, row rowScanner) (eventLeaseProjection, error) {
	var projection eventLeaseProjection
	var state, status string
	err := row.Scan(
		&state,
		&projection.owner,
		&projection.generation,
		&projection.expiresAt,
		&projection.cancelRequestedAt,
		&projection.attempt,
		&projection.auditGeneration,
		&projection.auditOwner,
		&projection.auditFinishedAt,
		&projection.auditOutcome,
		&status,
		&projection.eventCount,
		&projection.backendNow,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return eventLeaseProjection{}, queue.ErrNotFound
	}
	if err != nil {
		return eventLeaseProjection{}, classifyDatabaseError(ctx, "lock event lease", err)
	}
	if projection.generation < 0 || projection.attempt < 0 || projection.attempt > math.MaxInt32 || projection.eventCount < 0 {
		return eventLeaseProjection{}, fmt.Errorf("%w: invalid event lease counters", queue.ErrSchemaIncompatible)
	}
	projection.state = queue.QueueState(state)
	projection.jobStatus = domain.Status(status)
	projection.backendNow = projection.backendNow.UTC()
	if projection.backendNow.IsZero() {
		return eventLeaseProjection{}, fmt.Errorf("%w: invalid event backend clock", queue.ErrSchemaIncompatible)
	}
	if projection.expiresAt.Valid {
		projection.expiresAt.Time = projection.expiresAt.Time.UTC()
	}
	if projection.cancelRequestedAt.Valid {
		projection.cancelRequestedAt.Time = projection.cancelRequestedAt.Time.UTC()
	}
	return projection, nil
}

func (projection eventLeaseProjection) validate(token queue.LeaseToken) error {
	switch projection.state {
	case queue.QueueDone:
		if projection.owner.Valid || projection.expiresAt.Valid ||
			(projection.jobStatus != domain.StatusSucceeded && projection.jobStatus != domain.StatusCanceled) {
			return fmt.Errorf("%w: done queue entry has invalid projection", queue.ErrSchemaIncompatible)
		}
		return queue.ErrTerminal
	case queue.QueueDead:
		if projection.owner.Valid || projection.expiresAt.Valid || projection.jobStatus != domain.StatusFailed {
			return fmt.Errorf("%w: dead queue entry has invalid projection", queue.ErrSchemaIncompatible)
		}
		return queue.ErrTerminal
	case queue.QueueAvailable, queue.QueueRetryWait:
		if projection.jobStatus != domain.StatusQueued || projection.owner.Valid || projection.expiresAt.Valid {
			return fmt.Errorf("%w: waiting queue entry has invalid projection", queue.ErrSchemaIncompatible)
		}
		return queue.ErrLeaseLost
	case queue.QueueLeased:
		if projection.jobStatus != domain.StatusRunning || !projection.owner.Valid || !projection.expiresAt.Valid || projection.generation == 0 || projection.attempt == 0 ||
			!projection.auditGeneration.Valid || projection.auditGeneration.Int64 != projection.generation ||
			!projection.auditOwner.Valid || projection.auditOwner.String != projection.owner.String ||
			projection.auditFinishedAt.Valid || projection.auditOutcome.Valid {
			return fmt.Errorf("%w: leased queue entry has invalid projection", queue.ErrSchemaIncompatible)
		}
	default:
		return fmt.Errorf("%w: unknown queue state", queue.ErrSchemaIncompatible)
	}

	if projection.owner.String != token.Owner ||
		uint64(projection.generation) != token.Generation ||
		!projection.expiresAt.Time.Equal(token.ExpiresAt.UTC()) {
		return queue.ErrLeaseLost
	}
	if projection.cancelRequestedAt.Valid {
		return queue.ErrCancelRequested
	}
	if !projection.expiresAt.Time.After(projection.backendNow) {
		return queue.ErrLeaseLost
	}
	if projection.eventCount == math.MaxInt64 {
		return fmt.Errorf("%w: event sequence exhausted", queue.ErrSchemaIncompatible)
	}
	return nil
}

func (writer *EventWriter) confirmCommittedEvent(ctx context.Context, event domain.Event, token queue.LeaseToken, attempt int64) bool {
	var eventType string
	var storedOwner string
	var dataMatches bool
	var storedAttempt, storedGeneration, eventCount int64
	var createdAt time.Time
	err := writer.db.QueryRowContext(ctx, `
SELECT
    events.event_type,
    events.event_data = $3::jsonb AS data_matches,
    events.attempt,
    events.lease_generation,
    attempts.lease_owner,
    events.created_at,
    jobs.event_count
FROM hecaton.events AS events
JOIN hecaton.jobs AS jobs ON jobs.job_id = events.job_id
JOIN hecaton.attempts AS attempts
    ON attempts.job_id = events.job_id
    AND attempts.attempt = events.attempt
    AND attempts.lease_generation = events.lease_generation
WHERE events.job_id = $1 AND events.sequence = $2
`, event.JobID, int64(event.Seq), string(event.Data)).Scan(
		&eventType,
		&dataMatches,
		&storedAttempt,
		&storedGeneration,
		&storedOwner,
		&createdAt,
		&eventCount,
	)
	return err == nil &&
		eventType == event.Type && dataMatches &&
		storedAttempt == attempt && storedGeneration == int64(token.Generation) && storedOwner == token.Owner &&
		createdAt.UTC().Equal(event.At) && createdAt.Before(token.ExpiresAt) && eventCount >= int64(event.Seq)
}
