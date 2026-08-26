package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
	queue "github.com/zfusx/hecaton/internal/store"
)

func TestEnqueueCommitsAtomicAdmission(t *testing.T) {
	script := compatibleScript()
	enqueuer, closeDB := newScriptEnqueuer(t, script)
	defer closeDB()

	job, inserted, err := enqueuer.Enqueue(context.Background(), enqueueRequest("idem", "hash"), queue.Admission{WaitingCapacity: 4})
	if err != nil {
		t.Fatal(err)
	}
	if !inserted || job.CreatedAt.IsZero() || job.CreatedAt.Location() != time.UTC {
		t.Fatalf("unexpected enqueue result: inserted=%v job=%+v", inserted, job)
	}
	if executions := script.Executions(); len(executions) != 3 {
		t.Fatalf("execution count = %d, want 3", len(executions))
	} else {
		required := []string{
			"INSERT INTO hecaton.jobs",
			"INSERT INTO hecaton.queue_entries",
			"UPDATE hecaton.queue_counters",
		}
		for index, fragment := range required {
			if !strings.Contains(executions[index], fragment) {
				t.Errorf("execution %d does not contain %q", index, fragment)
			}
		}
		if !strings.Contains(executions[0], "ON CONFLICT (idempotency_key)") {
			t.Error("job insert does not resolve concurrent idempotency")
		}
		if !strings.Contains(executions[2], "waiting = $3") {
			t.Error("counter update is not fenced by the locked value")
		}
	}
	queries := script.Queries()
	if len(queries) != 2 || !strings.Contains(queries[0], "FOR UPDATE") || !strings.Contains(queries[0], "clock_timestamp()") {
		t.Fatalf("admission queries = %v", queries)
	}
	if transactions := script.Transactions(); strings.Join(transactions, ",") != "begin,commit" {
		t.Fatalf("transactions = %v", transactions)
	}
}

func TestEnqueueReturnsIdempotentJobBeforeCapacityCheck(t *testing.T) {
	script := compatibleScript()
	script.lockedCounter[0][0] = int64(4)
	script.job = existingJobRow("idem", "hash")
	enqueuer, closeDB := newScriptEnqueuer(t, script)
	defer closeDB()

	job, inserted, err := enqueuer.Enqueue(context.Background(), enqueueRequest("idem", "hash"), queue.Admission{WaitingCapacity: 4})
	if err != nil || inserted || job.ID != "fedcba9876543210fedcba9876543210" {
		t.Fatalf("job=%+v inserted=%v error=%v", job, inserted, err)
	}
	if len(script.Executions()) != 0 {
		t.Fatal("idempotent replay executed a write")
	}
	if transactions := script.Transactions(); strings.Join(transactions, ",") != "begin,rollback" {
		t.Fatalf("transactions = %v", transactions)
	}
}

func TestEnqueueRejectsIdempotencyConflict(t *testing.T) {
	script := compatibleScript()
	script.job = existingJobRow("idem", "other-hash")
	enqueuer, closeDB := newScriptEnqueuer(t, script)
	defer closeDB()

	_, _, err := enqueuer.Enqueue(context.Background(), enqueueRequest("idem", "hash"), queue.Admission{WaitingCapacity: 4})
	if !errors.Is(err, queue.ErrIdempotencyConflict) {
		t.Fatalf("error = %v, want ErrIdempotencyConflict", err)
	}
	assertRolledBackWithoutCommit(t, script)
}

func TestEnqueueRejectsFullQueueWithoutWrites(t *testing.T) {
	script := compatibleScript()
	script.lockedCounter[0][0] = int64(4)
	enqueuer, closeDB := newScriptEnqueuer(t, script)
	defer closeDB()

	_, _, err := enqueuer.Enqueue(context.Background(), enqueueRequest("", "hash"), queue.Admission{WaitingCapacity: 4})
	if !errors.Is(err, queue.ErrQueueFull) {
		t.Fatalf("error = %v, want ErrQueueFull", err)
	}
	if len(script.Executions()) != 0 {
		t.Fatal("full queue executed a write")
	}
	assertRolledBackWithoutCommit(t, script)
}

func TestEnqueueResolvesInsertConflict(t *testing.T) {
	script := compatibleScript()
	script.jobInsertRows = 0
	script.idempotencyJobs = [][][]driver.Value{nil, existingJobRow("idem", "hash")}
	enqueuer, closeDB := newScriptEnqueuer(t, script)
	defer closeDB()

	job, inserted, err := enqueuer.Enqueue(context.Background(), enqueueRequest("idem", "hash"), queue.Admission{WaitingCapacity: 4})
	if err != nil || inserted || job.ID == "" {
		t.Fatalf("job=%+v inserted=%v error=%v", job, inserted, err)
	}
	if len(script.Executions()) != 1 {
		t.Fatalf("execution count = %d, want 1", len(script.Executions()))
	}
	assertRolledBackWithoutCommit(t, script)
}

func TestEnqueueRollsBackEveryPartialWriteFailure(t *testing.T) {
	tests := map[string]func(*databaseScript){
		"job insert":        func(script *databaseScript) { script.jobInsertErr = errors.New("job insert failed") },
		"queue entry":       func(script *databaseScript) { script.entryErr = errors.New("entry insert failed") },
		"counter update":    func(script *databaseScript) { script.updateErr = errors.New("counter update failed") },
		"counter row count": func(script *databaseScript) { script.updateRows = 0 },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			script := compatibleScript()
			mutate(script)
			enqueuer, closeDB := newScriptEnqueuer(t, script)
			defer closeDB()

			_, _, err := enqueuer.Enqueue(context.Background(), enqueueRequest("", "hash"), queue.Admission{WaitingCapacity: 4})
			if !errors.Is(err, queue.ErrBackendUnavailable) {
				t.Fatalf("error = %v, want ErrBackendUnavailable", err)
			}
			assertRolledBackWithoutCommit(t, script)
		})
	}
}

func TestEnqueueClassifiesTransactionSetupFailures(t *testing.T) {
	tests := map[string]struct {
		mutate func(*databaseScript)
		want   error
	}{
		"begin": {
			mutate: func(script *databaseScript) { script.beginErr = errors.New("offline") },
			want:   queue.ErrBackendUnavailable,
		},
		"counter query": {
			mutate: func(script *databaseScript) { script.counterErr = errors.New("offline") },
			want:   queue.ErrBackendUnavailable,
		},
		"counter missing": {
			mutate: func(script *databaseScript) { script.lockedCounter = nil },
			want:   queue.ErrSchemaIncompatible,
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			script := compatibleScript()
			test.mutate(script)
			enqueuer, closeDB := newScriptEnqueuer(t, script)
			defer closeDB()

			_, _, err := enqueuer.Enqueue(context.Background(), enqueueRequest("", "hash"), queue.Admission{WaitingCapacity: 4})
			if !errors.Is(err, test.want) {
				t.Fatalf("error = %v, want %v", err, test.want)
			}
		})
	}
}

func TestEnqueueConfirmsAmbiguousCommitByJobID(t *testing.T) {
	script := compatibleScript()
	script.commitErr = errors.New("connection lost during commit")
	script.job = existingJobRow("idem", "hash")
	script.job[0][0] = "0123456789abcdef0123456789abcdef"
	script.idempotencyJobs = [][][]driver.Value{nil}
	enqueuer, closeDB := newScriptEnqueuer(t, script)
	defer closeDB()

	job, inserted, err := enqueuer.Enqueue(context.Background(), enqueueRequest("idem", "hash"), queue.Admission{WaitingCapacity: 4})
	if err != nil || !inserted || job.ID != "0123456789abcdef0123456789abcdef" {
		t.Fatalf("job=%+v inserted=%v error=%v", job, inserted, err)
	}
	if transactions := script.Transactions(); strings.Join(transactions, ",") != "begin,commit" {
		t.Fatalf("transactions = %v", transactions)
	}
}

func TestEnqueueReturnsBackendErrorWhenCommitCannotBeConfirmed(t *testing.T) {
	script := compatibleScript()
	script.commitErr = errors.New("connection lost during commit")
	script.job = nil
	enqueuer, closeDB := newScriptEnqueuer(t, script)
	defer closeDB()

	_, _, err := enqueuer.Enqueue(context.Background(), enqueueRequest("", "hash"), queue.Admission{WaitingCapacity: 4})
	if !errors.Is(err, queue.ErrBackendUnavailable) {
		t.Fatalf("error = %v, want ErrBackendUnavailable", err)
	}
}

func TestEnqueueRejectsInvalidInputBeforeTransaction(t *testing.T) {
	tests := []queue.EnqueueRequest{
		{Job: domain.Job{Status: domain.StatusQueued}, MaxAttempts: 1},
		{Job: domain.Job{ID: "job", Status: domain.StatusRunning}, MaxAttempts: 1},
		{Job: domain.Job{ID: "job", Status: domain.StatusQueued}},
	}
	for index, request := range tests {
		t.Run(string(rune('a'+index)), func(t *testing.T) {
			script := compatibleScript()
			enqueuer, closeDB := newScriptEnqueuer(t, script)
			defer closeDB()

			if _, _, err := enqueuer.Enqueue(context.Background(), request, queue.Admission{WaitingCapacity: 1}); err == nil {
				t.Fatal("expected validation error")
			}
			if len(script.Transactions()) != 0 {
				t.Fatal("invalid input opened a transaction")
			}
		})
	}
}

func newScriptEnqueuer(t *testing.T, script *databaseScript) (*Enqueuer, func()) {
	t.Helper()
	db := sql.OpenDB(scriptConnector{script: script})
	enqueuer, err := NewEnqueuer(db)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	return enqueuer, func() { _ = db.Close() }
}

func enqueueRequest(key, requestHash string) queue.EnqueueRequest {
	return queue.EnqueueRequest{
		Job: domain.Job{
			ID:             "0123456789abcdef0123456789abcdef",
			Status:         domain.StatusQueued,
			Prompt:         "prompt",
			Model:          "model",
			Sandbox:        "read-only",
			IdempotencyKey: key,
			RequestHash:    requestHash,
		},
		MaxAttempts: 3,
	}
}

func existingJobRow(key, requestHash string) [][]driver.Value {
	return [][]driver.Value{{
		"fedcba9876543210fedcba9876543210",
		"queued",
		"prompt",
		"model",
		"read-only",
		key,
		requestHash,
		time.Date(2026, 8, 25, 14, 0, 0, 0, time.UTC),
		nil,
		nil,
		"",
		"",
		int64(0),
	}}
}

func assertRolledBackWithoutCommit(t *testing.T, script *databaseScript) {
	t.Helper()
	transactions := script.Transactions()
	if strings.Join(transactions, ",") != "begin,rollback" {
		t.Fatalf("transactions = %v, want begin,rollback", transactions)
	}
}
