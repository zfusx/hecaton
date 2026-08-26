package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
	queue "github.com/zfusx/hecaton/internal/store"
)

// Reader is the read-only PostgreSQL projection used by the future shared
// QueueStore. sql.DB owns driver selection and connection pooling.
type Reader struct {
	db *sql.DB
}

func NewReader(db *sql.DB) (*Reader, error) {
	if db == nil {
		return nil, errors.New("postgres reader requires a database handle")
	}
	return &Reader{db: db}, nil
}

func (reader *Reader) Probe(ctx context.Context) error {
	return VerifySchema(ctx, reader.db)
}

func (reader *Reader) Get(ctx context.Context, jobID string) (domain.Job, error) {
	return scanJob(ctx, reader.db.QueryRowContext(ctx, `
SELECT
    job_id, status, prompt, model, sandbox, idempotency_key, request_hash,
    created_at, started_at, finished_at, result, error, event_count
FROM hecaton.jobs
WHERE job_id = $1
`, jobID))
}

func (reader *Reader) EventsAfter(ctx context.Context, jobID string, after uint64) ([]domain.Event, error) {
	job, err := reader.Get(ctx, jobID)
	if err != nil {
		return nil, err
	}
	if after >= job.EventCount {
		return []domain.Event{}, nil
	}

	rows, err := reader.db.QueryContext(ctx, `
SELECT sequence, event_type, event_data, created_at
FROM hecaton.events
WHERE job_id = $1 AND sequence > $2
ORDER BY sequence
`, jobID, after)
	if err != nil {
		return nil, classifyDatabaseError(ctx, "read events", err)
	}
	defer rows.Close()

	initialCapacity := job.EventCount - after
	if initialCapacity > 128 {
		initialCapacity = 128
	}
	events := make([]domain.Event, 0, int(initialCapacity))
	expected := after + 1
	for rows.Next() {
		var sequence int64
		var eventType string
		var data []byte
		var createdAt time.Time
		if err := rows.Scan(&sequence, &eventType, &data, &createdAt); err != nil {
			return nil, classifyDatabaseError(ctx, "scan event", err)
		}
		if sequence <= 0 || uint64(sequence) != expected || eventType == "" || !json.Valid(data) {
			return nil, fmt.Errorf("%w: invalid or noncontiguous event projection", queue.ErrSchemaIncompatible)
		}
		events = append(events, domain.Event{
			Seq:   uint64(sequence),
			JobID: jobID,
			Type:  eventType,
			At:    createdAt.UTC(),
			Data:  append(json.RawMessage(nil), data...),
		})
		expected++
	}
	if err := rows.Err(); err != nil {
		return nil, classifyDatabaseError(ctx, "iterate events", err)
	}
	if uint64(len(events)) < job.EventCount-after {
		return nil, fmt.Errorf("%w: event projection ends before recorded event count", queue.ErrSchemaIncompatible)
	}
	return events, nil
}

func (reader *Reader) Stats(ctx context.Context) (queue.QueueStats, error) {
	var waiting, leased, retryWaiting, dead, oldestMilliseconds int64
	err := reader.db.QueryRowContext(ctx, `
WITH operation_clock AS (
    SELECT clock_timestamp() AS backend_now
)
SELECT
    counters.waiting,
    counters.leased,
    counters.retry_wait,
    counters.dead,
    COALESCE(
        GREATEST(
            0,
            floor(EXTRACT(EPOCH FROM (clock.backend_now - MIN(entries.available_at))) * 1000)::bigint
        ),
        0
    )
FROM hecaton.queue_counters AS counters
CROSS JOIN operation_clock AS clock
LEFT JOIN hecaton.queue_entries AS entries
    ON entries.queue_state IN ('available', 'retry_wait')
    AND entries.available_at <= clock.backend_now
WHERE counters.queue_name = $1
GROUP BY counters.waiting, counters.leased, counters.retry_wait, counters.dead, clock.backend_now
`, DefaultQueueName).Scan(&waiting, &leased, &retryWaiting, &dead, &oldestMilliseconds)
	if errors.Is(err, sql.ErrNoRows) {
		return queue.QueueStats{}, fmt.Errorf("%w: default queue counter is absent", queue.ErrSchemaIncompatible)
	}
	if err != nil {
		return queue.QueueStats{}, classifyDatabaseError(ctx, "read queue statistics", err)
	}

	values := []int64{waiting, leased, retryWaiting, dead, oldestMilliseconds}
	for _, value := range values {
		if value < 0 || (strconv.IntSize == 32 && value > math.MaxInt32) {
			return queue.QueueStats{}, fmt.Errorf("%w: queue statistic is outside supported range", queue.ErrSchemaIncompatible)
		}
	}
	if oldestMilliseconds > math.MaxInt64/int64(time.Millisecond) {
		return queue.QueueStats{}, fmt.Errorf("%w: oldest available age overflows duration", queue.ErrSchemaIncompatible)
	}

	return queue.QueueStats{
		Waiting:            int(waiting),
		Leased:             int(leased),
		RetryWaiting:       int(retryWaiting),
		Dead:               int(dead),
		OldestAvailableAge: time.Duration(oldestMilliseconds) * time.Millisecond,
	}, nil
}

type rowScanner interface {
	Scan(...any) error
}

func scanJob(ctx context.Context, row rowScanner) (domain.Job, error) {
	var job domain.Job
	var status string
	var idempotencyKey sql.NullString
	var startedAt, finishedAt sql.NullTime
	var eventCount int64
	err := row.Scan(
		&job.ID,
		&status,
		&job.Prompt,
		&job.Model,
		&job.Sandbox,
		&idempotencyKey,
		&job.RequestHash,
		&job.CreatedAt,
		&startedAt,
		&finishedAt,
		&job.Result,
		&job.Error,
		&eventCount,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Job{}, queue.ErrNotFound
	}
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return domain.Job{}, ctxErr
		}
		return domain.Job{}, classifyDatabaseError(ctx, "read job", err)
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
	if eventCount < 0 || !validJobProjection(job) {
		return domain.Job{}, fmt.Errorf("%w: invalid job projection", queue.ErrSchemaIncompatible)
	}
	job.EventCount = uint64(eventCount)
	return job, nil
}

func validJobProjection(job domain.Job) bool {
	if job.ID == "" || job.CreatedAt.IsZero() {
		return false
	}
	switch job.Status {
	case domain.StatusQueued, domain.StatusRunning:
		return job.FinishedAt == nil
	case domain.StatusSucceeded, domain.StatusFailed, domain.StatusCanceled:
		return job.FinishedAt != nil
	default:
		return false
	}
}
