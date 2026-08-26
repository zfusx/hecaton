package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	queue "github.com/zfusx/hecaton/internal/store"
)

func TestCancelWaitingCommitsTerminalEventAndExactCounters(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 18, 5, 0, 0, time.UTC)
	token := failureToken(backendNow.Add(time.Minute))
	tests := map[string]struct {
		row        []driver.Value
		counter    []driver.Value
		generation int64
		attempt    int64
		retryDelta string
	}{
		"before first claim": {
			row: cancellationAvailableRow(backendNow, 4), counter: []driver.Value{int64(3), int64(1), int64(0), int64(2)}, retryDelta: "$10",
		},
		"retry waiting": {
			row: cancellationRetryRow(token, backendNow, 1, 3, 4), counter: []driver.Value{int64(3), int64(1), int64(2), int64(2)},
			generation: int64(token.Generation), attempt: 1, retryDelta: "$10",
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			script := cancellationScript(test.row)
			script.cancellationCounter = [][]driver.Value{test.counter}
			script.cancelWaiting = [][][]driver.Value{{cancellationJobRow(token.JobID, "canceled", queuedCancellationMessage, nil, &backendNow, 5)}}
			canceler, closeDB := newScriptCanceler(t, script)
			defer closeDB()

			result, err := canceler.Cancel(context.Background(), token.JobID)
			if err != nil {
				t.Fatal(err)
			}
			if result.Requested || result.AlreadyTerminal || result.Job.Status != "canceled" || result.Job.Error != queuedCancellationMessage || result.Job.EventCount != 5 {
				t.Fatalf("result = %+v", result)
			}
			queries := script.Queries()
			if len(queries) != 3 {
				t.Fatalf("query count = %d, want 3", len(queries))
			}
			for _, fragment := range []string{
				"WITH waiting_cancellation AS MATERIALIZED", "entries.queue_state = $2", "jobs.status = 'queued'",
				"INSERT INTO hecaton.events", "NULLIF($4, 0)", "NULLIF($3, 0)", "'terminal'", "$7::jsonb",
				"status = 'canceled'", "queue_state = 'done'", "last_failure_code = 'canceled'",
				"waiting = counters.waiting - 1", "retry_wait = counters.retry_wait - $10",
				"counters.waiting = $11", "counters.leased = $12", "counters.retry_wait = $13", "counters.dead = $14",
			} {
				if !strings.Contains(queries[2], fragment) {
					t.Errorf("waiting cancellation does not contain %q", fragment)
				}
			}
			if transactions := strings.Join(script.Transactions(), ","); transactions != "begin,commit" {
				t.Fatalf("transactions = %s", transactions)
			}
		})
	}
}

func TestCancelLeasedJobRecordsDurableRequestWithoutReleasingLease(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 18, 5, 0, 0, time.UTC)
	token := failureToken(backendNow.Add(time.Minute))
	script := cancellationScript(failureLeasedRow(token, backendNow, nil, 1, 3, 4))
	script.cancelRequests = [][][]driver.Value{{cancellationJobRow(token.JobID, "running", "", &backendNow, nil, 4)}}
	canceler, closeDB := newScriptCanceler(t, script)
	defer closeDB()

	result, err := canceler.Cancel(context.Background(), token.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Requested || result.AlreadyTerminal || result.Job.Status != "running" || result.Job.EventCount != 4 {
		t.Fatalf("result = %+v", result)
	}
	queries := script.Queries()
	if len(queries) != 2 {
		t.Fatalf("queries = %v", queries)
	}
	for _, fragment := range []string{
		"WITH requested_cancellation AS", "cancel_requested_at = $5", "entries.queue_state = 'leased'",
		"entries.lease_owner = $2", "entries.lease_generation = $3", "entries.lease_expires_at = $4",
		"attempts.finished_at IS NULL", "attempts.final_lease_expires_at IS NULL",
	} {
		if !strings.Contains(queries[1], fragment) {
			t.Errorf("lease cancellation request does not contain %q", fragment)
		}
	}
	if strings.Contains(queries[1], "lease_owner = NULL") || strings.Contains(queries[1], "queue_state = 'done'") {
		t.Fatal("lease cancellation request released ownership or completed the job")
	}
	if transactions := strings.Join(script.Transactions(), ","); transactions != "begin,commit" {
		t.Fatalf("transactions = %s", transactions)
	}
}

func TestCancelIsIdempotentForRequestedAndTerminalJobs(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 18, 5, 0, 0, time.UTC)
	token := failureToken(backendNow.Add(time.Minute))
	tests := map[string]struct {
		row             []driver.Value
		job             []driver.Value
		requested       bool
		alreadyTerminal bool
	}{
		"already requested": {
			row: failureLeasedRow(token, backendNow, backendNow.Add(-time.Second), 1, 3, 4),
			job: cancellationJobRow(token.JobID, "running", "", &backendNow, nil, 4), requested: true,
		},
		"already canceled": {
			row: []driver.Value{"done", nil, int64(0), nil, nil, int64(0), int64(3), nil, nil, nil, nil, nil, "canceled", int64(1), backendNow},
			job: cancellationJobRow(token.JobID, "canceled", queuedCancellationMessage, nil, &backendNow, 1), alreadyTerminal: true,
		},
		"already succeeded": {
			row: failureTerminalProjection(token, backendNow, "done", "succeeded", "succeeded", 5),
			job: cancellationJobRow(token.JobID, "succeeded", "", &backendNow, &backendNow, 5), alreadyTerminal: true,
		},
		"already failed": {
			row: failureTerminalProjection(token, backendNow, "dead", "failed", "permanent", 5),
			job: cancellationJobRow(token.JobID, "failed", "failed", &backendNow, &backendNow, 5), alreadyTerminal: true,
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			script := cancellationScript(test.row)
			script.job = [][]driver.Value{test.job}
			canceler, closeDB := newScriptCanceler(t, script)
			defer closeDB()

			result, err := canceler.Cancel(context.Background(), token.JobID)
			if err != nil || result.Requested != test.requested || result.AlreadyTerminal != test.alreadyTerminal {
				t.Fatalf("result=%+v error=%v", result, err)
			}
			if queries := script.Queries(); len(queries) != 2 || !strings.Contains(queries[1], "FROM hecaton.jobs") {
				t.Fatalf("queries = %v", queries)
			}
			if transactions := strings.Join(script.Transactions(), ","); transactions != "begin,rollback" {
				t.Fatalf("transactions = %s", transactions)
			}
		})
	}
}

func TestCancelRejectsMissingAndIncompatibleState(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 18, 5, 0, 0, time.UTC)
	token := failureToken(backendNow.Add(time.Minute))
	badAvailableGeneration := cancellationAvailableRow(backendNow, 1)
	badAvailableGeneration[2] = int64(1)
	missingRetryAudit := cancellationRetryRow(token, backendNow, 1, 3, 1)
	missingRetryAudit[7], missingRetryAudit[8] = nil, nil
	finishedLeaseAudit := failureLeasedRow(token, backendNow, nil, 1, 3, 1)
	finishedLeaseAudit[9], finishedLeaseAudit[10], finishedLeaseAudit[11] = backendNow, "permanent", token.ExpiresAt
	exhaustedEvents := cancellationAvailableRow(backendNow, math.MaxInt64)
	tests := map[string]struct {
		row  []driver.Value
		want error
	}{
		"missing":                  {nil, queue.ErrNotFound},
		"available generation":     {badAvailableGeneration, queue.ErrSchemaIncompatible},
		"retry missing audit":      {missingRetryAudit, queue.ErrSchemaIncompatible},
		"leased finished audit":    {finishedLeaseAudit, queue.ErrSchemaIncompatible},
		"event sequence exhausted": {exhaustedEvents, queue.ErrSchemaIncompatible},
		"unknown state":            {[]driver.Value{"unknown", nil, int64(0), nil, nil, int64(0), int64(3), nil, nil, nil, nil, nil, "queued", int64(0), backendNow}, queue.ErrSchemaIncompatible},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			script := cancellationScript(test.row)
			canceler, closeDB := newScriptCanceler(t, script)
			defer closeDB()
			_, err := canceler.Cancel(context.Background(), token.JobID)
			if !errors.Is(err, test.want) {
				t.Fatalf("error = %v, want %v", err, test.want)
			}
			assertRolledBackWithoutCommit(t, script)
		})
	}
}

func TestCancelRejectsInvalidCountersAndMutationFailures(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 18, 5, 0, 0, time.UTC)
	jobID := failureToken(backendNow.Add(time.Minute)).JobID
	tests := map[string]func(*databaseScript){
		"begin":           func(script *databaseScript) { script.beginErr = errors.New("offline") },
		"projection":      func(script *databaseScript) { script.cancellationLeaseErr = errors.New("offline") },
		"counter":         func(script *databaseScript) { script.cancellationCounterErr = errors.New("offline") },
		"missing counter": func(script *databaseScript) { script.cancellationCounter = nil },
		"zero waiting": func(script *databaseScript) {
			script.cancellationCounter = [][]driver.Value{{int64(0), int64(0), int64(0), int64(0)}}
		},
		"mutation":         func(script *databaseScript) { script.cancelWaitingErr = errors.New("offline") },
		"missing mutation": func(script *databaseScript) { script.cancelWaiting = nil },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			script := cancellationScript(cancellationAvailableRow(backendNow, 0))
			script.cancelWaiting = [][][]driver.Value{{cancellationJobRow(jobID, "canceled", queuedCancellationMessage, nil, &backendNow, 1)}}
			mutate(script)
			canceler, closeDB := newScriptCanceler(t, script)
			defer closeDB()
			_, err := canceler.Cancel(context.Background(), jobID)
			if name == "missing counter" || name == "zero waiting" {
				if !errors.Is(err, queue.ErrSchemaIncompatible) {
					t.Fatalf("error = %v, want ErrSchemaIncompatible", err)
				}
			} else if !errors.Is(err, queue.ErrBackendUnavailable) {
				t.Fatalf("error = %v, want ErrBackendUnavailable", err)
			}
		})
	}

	t.Run("lease request mutation", func(t *testing.T) {
		token := failureToken(backendNow.Add(time.Minute))
		for name, mutate := range map[string]func(*databaseScript){
			"query":   func(script *databaseScript) { script.cancelRequestErr = errors.New("offline") },
			"no rows": func(script *databaseScript) { script.cancelRequests = nil },
		} {
			t.Run(name, func(t *testing.T) {
				script := cancellationScript(failureLeasedRow(token, backendNow, nil, 1, 3, 1))
				script.cancelRequests = [][][]driver.Value{{cancellationJobRow(jobID, "running", "", &backendNow, nil, 1)}}
				mutate(script)
				canceler, closeDB := newScriptCanceler(t, script)
				defer closeDB()
				_, err := canceler.Cancel(context.Background(), jobID)
				if !errors.Is(err, queue.ErrBackendUnavailable) {
					t.Fatalf("error = %v, want ErrBackendUnavailable", err)
				}
			})
		}
	})
}

func TestCancelConfirmsAmbiguousCommitsByOutcomeEvidence(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 18, 5, 0, 0, time.UTC)
	token := failureToken(backendNow.Add(time.Minute))
	t.Run("lease request", func(t *testing.T) {
		script := cancellationScript(failureLeasedRow(token, backendNow, nil, 1, 3, 4))
		script.cancelRequests = [][][]driver.Value{{cancellationJobRow(token.JobID, "running", "", &backendNow, nil, 4)}}
		script.commitErr = errors.New("connection lost")
		script.cancelConfirmations = [][][]driver.Value{{cancellationJobRow(token.JobID, "running", "", &backendNow, nil, 4)}}
		canceler, closeDB := newScriptCanceler(t, script)
		defer closeDB()
		result, err := canceler.Cancel(context.Background(), token.JobID)
		if err != nil || !result.Requested {
			t.Fatalf("result=%+v error=%v", result, err)
		}
	})

	t.Run("waiting terminal", func(t *testing.T) {
		projection := cancellationAvailableRow(backendNow, 4)
		script := cancellationScript(projection)
		script.cancelWaiting = [][][]driver.Value{{cancellationJobRow(token.JobID, "canceled", queuedCancellationMessage, nil, &backendNow, 5)}}
		script.commitErr = errors.New("connection lost")
		script.cancelEvidence = [][][]driver.Value{{cancellationEvidenceRow(token.JobID, backendNow, 0, 0, 5, true)}}
		canceler, closeDB := newScriptCanceler(t, script)
		defer closeDB()
		result, err := canceler.Cancel(context.Background(), token.JobID)
		if err != nil || result.Job.Status != "canceled" {
			t.Fatalf("result=%+v error=%v", result, err)
		}
	})

	t.Run("unconfirmed", func(t *testing.T) {
		script := cancellationScript(cancellationAvailableRow(backendNow, 4))
		script.cancelWaiting = [][][]driver.Value{{cancellationJobRow(token.JobID, "canceled", queuedCancellationMessage, nil, &backendNow, 5)}}
		script.commitErr = errors.New("connection lost")
		script.cancelEvidence = [][][]driver.Value{{cancellationEvidenceRow(token.JobID, backendNow, 0, 0, 5, false)}}
		canceler, closeDB := newScriptCanceler(t, script)
		defer closeDB()
		_, err := canceler.Cancel(context.Background(), token.JobID)
		if !errors.Is(err, queue.ErrBackendUnavailable) {
			t.Fatalf("error = %v, want ErrBackendUnavailable", err)
		}
	})

	t.Run("lease request unconfirmed", func(t *testing.T) {
		script := cancellationScript(failureLeasedRow(token, backendNow, nil, 1, 3, 4))
		script.cancelRequests = [][][]driver.Value{{cancellationJobRow(token.JobID, "running", "", &backendNow, nil, 4)}}
		script.commitErr = errors.New("connection lost")
		script.cancelConfirmErr = errors.New("offline")
		canceler, closeDB := newScriptCanceler(t, script)
		defer closeDB()
		_, err := canceler.Cancel(context.Background(), token.JobID)
		if !errors.Is(err, queue.ErrBackendUnavailable) {
			t.Fatalf("error = %v, want ErrBackendUnavailable", err)
		}
	})
}

func TestCancelRejectsInvalidInputBeforeTransaction(t *testing.T) {
	script := compatibleScript()
	canceler, closeDB := newScriptCanceler(t, script)
	if _, err := canceler.Cancel(context.Background(), " "); err == nil {
		t.Fatal("expected validation error")
	}
	if len(script.Transactions()) != 0 {
		t.Fatal("invalid input opened a transaction")
	}
	closeDB()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	script = compatibleScript()
	canceler, closeDB = newScriptCanceler(t, script)
	defer closeDB()
	if _, err := canceler.Cancel(ctx, "job"); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}

func TestNewCancelerRejectsNilDatabase(t *testing.T) {
	if _, err := NewCanceler(nil); err == nil {
		t.Fatal("expected nil database error")
	}
}

func newScriptCanceler(t *testing.T, script *databaseScript) (*Canceler, func()) {
	t.Helper()
	db := sql.OpenDB(scriptConnector{script: script})
	canceler, err := NewCanceler(db)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	return canceler, func() { _ = db.Close() }
}

func cancellationScript(row []driver.Value) *databaseScript {
	script := compatibleScript()
	if row != nil {
		script.cancellationLeases = [][][]driver.Value{{row}}
	}
	return script
}

func cancellationAvailableRow(backendNow time.Time, eventCount int64) []driver.Value {
	return []driver.Value{"available", nil, int64(0), nil, nil, int64(0), int64(3), nil, nil, nil, nil, nil, "queued", eventCount, backendNow}
}

func cancellationRetryRow(token queue.LeaseToken, backendNow time.Time, attempt, maxAttempts, eventCount int64) []driver.Value {
	return []driver.Value{
		"retry_wait", nil, int64(token.Generation), nil, nil, attempt, maxAttempts,
		int64(token.Generation), token.Owner, backendNow.Add(-time.Second), "retryable", token.ExpiresAt,
		"queued", eventCount, backendNow,
	}
}

func cancellationJobRow(jobID, status, message string, startedAt, finishedAt *time.Time, eventCount int64) []driver.Value {
	createdAt := time.Date(2026, 8, 25, 17, 55, 0, 0, time.UTC)
	var started, finished any
	if startedAt != nil {
		started = *startedAt
	}
	if finishedAt != nil {
		finished = *finishedAt
	}
	return []driver.Value{jobID, status, "prompt", "gpt-test", "workspace-write", nil, "request-hash", createdAt, started, finished, "", message, eventCount}
}

func cancellationEvidenceRow(jobID string, finishedAt time.Time, generation, attempt, eventCount int64, dataMatches bool) []driver.Value {
	job := cancellationJobRow(jobID, "canceled", queuedCancellationMessage, nil, &finishedAt, eventCount)
	var eventAttempt, eventGeneration any
	if attempt > 0 {
		eventAttempt, eventGeneration = attempt, generation
	}
	return append(job,
		"done", nil, generation, nil, nil, attempt, "canceled",
		eventCount, "terminal", dataMatches, eventAttempt, eventGeneration, finishedAt,
	)
}
