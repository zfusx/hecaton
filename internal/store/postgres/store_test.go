package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"
	"time"

	queue "github.com/zfusx/hecaton/internal/store"
)

func TestNewStoreComposesEveryQueueStoreCapabilityWithoutQuerying(t *testing.T) {
	script := compatibleScript()
	db := sql.OpenDB(scriptConnector{script: script})
	t.Cleanup(func() { _ = db.Close() })

	store, err := NewStore(db)
	if err != nil {
		t.Fatal(err)
	}
	if store.reader == nil || store.enqueuer == nil || store.claimer == nil ||
		store.heartbeater == nil || store.eventWriter == nil || store.completer == nil ||
		store.failer == nil || store.canceler == nil || store.recoverer == nil {
		t.Fatal("store omitted a QueueStore component")
	}
	if len(script.Queries()) != 0 || len(script.Executions()) != 0 || len(script.Transactions()) != 0 {
		t.Fatal("construction touched the database")
	}
}

func TestStoreDelegatesReadAndReadinessOperations(t *testing.T) {
	createdAt := time.Date(2026, 8, 25, 19, 0, 0, 0, time.UTC)
	script := compatibleScript()
	script.job = [][]driver.Value{{
		"0123456789abcdef0123456789abcdef", "queued", "prompt", "gpt-test",
		"workspace-write", nil, "request-hash", createdAt, nil, nil, "", "", int64(1),
	}}
	script.events = [][]driver.Value{{int64(1), "message", `{"text":"ok"}`, createdAt}}
	script.stats = [][]driver.Value{{int64(2), int64(1), int64(1), int64(0), int64(250)}}
	db := sql.OpenDB(scriptConnector{script: script})
	t.Cleanup(func() { _ = db.Close() })
	store, err := NewStore(db)
	if err != nil {
		t.Fatal(err)
	}

	job, err := store.Get(context.Background(), "0123456789abcdef0123456789abcdef")
	if err != nil || job.ID != "0123456789abcdef0123456789abcdef" {
		t.Fatalf("job=%+v error=%v", job, err)
	}
	events, err := store.EventsAfter(context.Background(), job.ID, 0)
	if err != nil || len(events) != 1 || events[0].Seq != 1 {
		t.Fatalf("events=%+v error=%v", events, err)
	}
	stats, err := store.Stats(context.Background())
	if err != nil || stats.Waiting != 2 || stats.Leased != 1 || stats.RetryWaiting != 1 {
		t.Fatalf("stats=%+v error=%v", stats, err)
	}
	if err := store.Probe(context.Background()); err != nil {
		t.Fatal(err)
	}
	if queries := len(script.Queries()); queries != 7 {
		t.Fatalf("query count = %d, want 7", queries)
	}
}

func TestStoreDelegatesMutationValidationWithoutOpeningTransactions(t *testing.T) {
	script := compatibleScript()
	db := sql.OpenDB(scriptConnector{script: script})
	t.Cleanup(func() { _ = db.Close() })
	store, err := NewStore(db)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	invalidToken := queue.LeaseToken{}

	checks := []func() error{
		func() error {
			_, _, err := store.Enqueue(ctx, queue.EnqueueRequest{}, queue.Admission{})
			return err
		},
		func() error {
			_, err := store.Claim(ctx, "", 0, 0)
			return err
		},
		func() error {
			_, err := store.Heartbeat(ctx, invalidToken, 0)
			return err
		},
		func() error {
			_, err := store.AppendEvent(ctx, invalidToken, queue.EventInput{})
			return err
		},
		func() error {
			_, err := store.Complete(ctx, invalidToken, queue.Completion{})
			return err
		},
		func() error {
			_, err := store.Fail(ctx, invalidToken, queue.Failure{})
			return err
		},
		func() error {
			_, err := store.Cancel(ctx, "")
			return err
		},
		func() error {
			_, err := store.RecoverExpired(ctx, 0)
			return err
		},
	}
	for index, check := range checks {
		if err := check(); err == nil {
			t.Fatalf("validation %d unexpectedly succeeded", index)
		}
	}
	if len(script.Queries()) != 0 || len(script.Executions()) != 0 || len(script.Transactions()) != 0 {
		t.Fatal("invalid mutations touched the database")
	}
}

func TestStorePreservesCanceledContextAcrossDelegates(t *testing.T) {
	script := compatibleScript()
	db := sql.OpenDB(scriptConnector{script: script})
	t.Cleanup(func() { _ = db.Close() })
	store, err := NewStore(db)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := store.Get(ctx, "0123456789abcdef0123456789abcdef"); !errors.Is(err, context.Canceled) {
		t.Fatalf("get error = %v", err)
	}
	if _, err := store.RecoverExpired(ctx, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("recover error = %v", err)
	}
}

func TestNewStoreRejectsNilDatabase(t *testing.T) {
	if _, err := NewStore(nil); err == nil {
		t.Fatal("expected nil database error")
	}
}
