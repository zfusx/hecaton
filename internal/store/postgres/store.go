package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
	queue "github.com/zfusx/hecaton/internal/store"
)

// Store composes the reviewed PostgreSQL components into the complete
// QueueStore boundary. Construction neither opens a connection nor applies a
// migration; callers must use Probe for readiness and operator tooling for
// schema changes.
type Store struct {
	reader      *Reader
	enqueuer    *Enqueuer
	claimer     *Claimer
	heartbeater *Heartbeater
	eventWriter *EventWriter
	completer   *Completer
	failer      *Failer
	canceler    *Canceler
	recoverer   *Recoverer
}

var _ queue.QueueStore = (*Store)(nil)

func NewStore(db *sql.DB) (*Store, error) {
	if db == nil {
		return nil, errors.New("postgres store requires a database handle")
	}
	reader, err := NewReader(db)
	if err != nil {
		return nil, err
	}
	enqueuer, err := NewEnqueuer(db)
	if err != nil {
		return nil, err
	}
	claimer, err := NewClaimer(db)
	if err != nil {
		return nil, err
	}
	heartbeater, err := NewHeartbeater(db)
	if err != nil {
		return nil, err
	}
	eventWriter, err := NewEventWriter(db)
	if err != nil {
		return nil, err
	}
	completer, err := NewCompleter(db)
	if err != nil {
		return nil, err
	}
	failer, err := NewFailer(db)
	if err != nil {
		return nil, err
	}
	canceler, err := NewCanceler(db)
	if err != nil {
		return nil, err
	}
	recoverer, err := NewRecoverer(db)
	if err != nil {
		return nil, err
	}
	return &Store{
		reader: reader, enqueuer: enqueuer, claimer: claimer,
		heartbeater: heartbeater, eventWriter: eventWriter,
		completer: completer, failer: failer, canceler: canceler,
		recoverer: recoverer,
	}, nil
}

func (store *Store) Enqueue(ctx context.Context, request queue.EnqueueRequest, admission queue.Admission) (domain.Job, bool, error) {
	return store.enqueuer.Enqueue(ctx, request, admission)
}

func (store *Store) Get(ctx context.Context, jobID string) (domain.Job, error) {
	return store.reader.Get(ctx, jobID)
}

func (store *Store) EventsAfter(ctx context.Context, jobID string, after uint64) ([]domain.Event, error) {
	return store.reader.EventsAfter(ctx, jobID, after)
}

func (store *Store) Claim(ctx context.Context, owner string, freeSlots int, leaseDuration time.Duration) ([]queue.Claim, error) {
	return store.claimer.Claim(ctx, owner, freeSlots, leaseDuration)
}

func (store *Store) Heartbeat(ctx context.Context, token queue.LeaseToken, leaseDuration time.Duration) (queue.LeaseToken, error) {
	return store.heartbeater.Heartbeat(ctx, token, leaseDuration)
}

func (store *Store) AppendEvent(ctx context.Context, token queue.LeaseToken, input queue.EventInput) (domain.Event, error) {
	return store.eventWriter.AppendEvent(ctx, token, input)
}

func (store *Store) Complete(ctx context.Context, token queue.LeaseToken, completion queue.Completion) (domain.Job, error) {
	return store.completer.Complete(ctx, token, completion)
}

func (store *Store) Fail(ctx context.Context, token queue.LeaseToken, failure queue.Failure) (queue.FailResult, error) {
	return store.failer.Fail(ctx, token, failure)
}

func (store *Store) Cancel(ctx context.Context, jobID string) (queue.CancelResult, error) {
	return store.canceler.Cancel(ctx, jobID)
}

func (store *Store) RecoverExpired(ctx context.Context, limit int) (queue.RecoverySummary, error) {
	return store.recoverer.RecoverExpired(ctx, limit)
}

func (store *Store) Stats(ctx context.Context) (queue.QueueStats, error) {
	return store.reader.Stats(ctx)
}

func (store *Store) Probe(ctx context.Context) error {
	return store.reader.Probe(ctx)
}
