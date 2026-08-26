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

func TestFailRetryCommitsFencedRequeueAndCounters(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 17, 40, 0, 0, time.UTC)
	token := failureToken(backendNow.Add(time.Minute))
	retryAt := backendNow.Add(5 * time.Second)
	script := failureScript(failureLeasedRow(token, backendNow, nil, 1, 3, 7))
	script.failureCounter = [][]driver.Value{{int64(4), int64(2), int64(1), int64(3)}}
	script.retryMutations = [][][]driver.Value{{failureJobRow(token.JobID, "queued", "try later", nil, 7)}}
	failer, closeDB := newScriptFailer(t, script)
	defer closeDB()

	result, err := failer.Fail(context.Background(), token, queue.Failure{
		Class: queue.FailureRetryable, Code: "runner_busy", Message: "try later", RetryAt: retryAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != queue.FailRetried || result.Job.Status != "queued" || result.Job.Error != "try later" || result.Job.EventCount != 7 {
		t.Fatalf("result = %+v", result)
	}

	queries := script.Queries()
	if len(queries) != 3 {
		t.Fatalf("query count = %d, want 3", len(queries))
	}
	for _, fragment := range []string{
		"WITH retry_lease AS MATERIALIZED", "entries.lease_owner = $2", "entries.lease_generation = $3",
		"entries.lease_expires_at = $4", "entries.cancel_requested_at IS NULL", "entries.attempt < entries.max_attempts",
		"outcome = 'retryable'", "final_lease_expires_at = $4", "status = 'queued'", "started_at = NULL",
		"queue_state = 'retry_wait'", "available_at = $10", "lease_owner = NULL", "last_failure_code = $8",
		"waiting = counters.waiting + 1", "leased = counters.leased - 1", "retry_wait = counters.retry_wait + 1",
		"counters.waiting = $11", "counters.leased = $12", "counters.retry_wait = $13", "counters.dead = $14",
	} {
		if !strings.Contains(queries[2], fragment) {
			t.Errorf("retry mutation does not contain %q", fragment)
		}
	}
	if transactions := strings.Join(script.Transactions(), ","); transactions != "begin,commit" {
		t.Fatalf("transactions = %s", transactions)
	}
}

func TestFailTerminalCommitsDeadLetterOrCancellation(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 17, 40, 0, 0, time.UTC)
	token := failureToken(backendNow.Add(time.Minute))
	tests := map[string]struct {
		failure     queue.Failure
		row         []driver.Value
		status      string
		outcome     queue.FailOutcome
		message     string
		queryChecks []string
	}{
		"permanent dead letter": {
			failure: queue.Failure{Class: queue.FailurePermanent, Code: "runner", Message: "runner stopped"},
			row:     failureLeasedRow(token, backendNow, nil, 1, 3, 7), status: "failed", outcome: queue.FailDead,
			message: "runner stopped", queryChecks: []string{"outcome = $9", "INSERT INTO hecaton.dead_letters", "failure_class, failure_code", "dead = counters.dead + $15"},
		},
		"exhausted retryable": {
			failure: queue.Failure{Class: queue.FailureRetryable, Code: "busy", Message: "still busy"},
			row:     failureLeasedRow(token, backendNow, nil, 3, 3, 7), status: "failed", outcome: queue.FailDead,
			message: "still busy", queryChecks: []string{"INSERT INTO hecaton.dead_letters", "FROM finished_queue WHERE $11 = 'failed'"},
		},
		"requested cancellation": {
			failure: queue.Failure{Class: queue.FailureCanceled, Code: "operator_cancel"},
			row:     failureLeasedRow(token, backendNow, backendNow.Add(-time.Second), 1, 3, 7), status: "canceled", outcome: queue.FailCanceled,
			message: "canceled", queryChecks: []string{"$14::boolean OR entries.cancel_requested_at IS NULL", "SELECT job_id FROM finished_queue WHERE $11 = 'canceled'"},
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			script := failureScript(test.row)
			script.failureCounter = [][]driver.Value{{int64(2), int64(1), int64(0), int64(4)}}
			script.terminalMutations = [][][]driver.Value{{failureJobRow(token.JobID, test.status, test.message, &backendNow, 8)}}
			failer, closeDB := newScriptFailer(t, script)
			defer closeDB()

			result, err := failer.Fail(context.Background(), token, test.failure)
			if err != nil {
				t.Fatal(err)
			}
			if result.Outcome != test.outcome || string(result.Job.Status) != test.status || result.Job.Error != test.message || result.Job.EventCount != 8 {
				t.Fatalf("result = %+v", result)
			}
			queries := script.Queries()
			if len(queries) != 3 || !strings.Contains(queries[2], "WITH terminal_lease AS MATERIALIZED") {
				t.Fatalf("queries = %v", queries)
			}
			for _, fragment := range append([]string{
				"INSERT INTO hecaton.events", "'terminal'", "$12::jsonb", "final_lease_expires_at = $4",
				"finished_at = $5", "lease_owner = NULL", "lease_expires_at = NULL", "leased = counters.leased - 1",
				"counters.waiting = $16", "counters.leased = $17", "counters.retry_wait = $18", "counters.dead = $19",
			}, test.queryChecks...) {
				if !strings.Contains(queries[2], fragment) {
					t.Errorf("terminal mutation does not contain %q", fragment)
				}
			}
		})
	}
}

func TestFailReturnsExactTerminalOutcomeWithoutWriting(t *testing.T) {
	finishedAt := time.Date(2026, 8, 25, 17, 40, 0, 0, time.UTC)
	token := failureToken(finishedAt.Add(time.Minute))
	tests := map[string]struct {
		row      []driver.Value
		evidence []driver.Value
		outcome  queue.FailOutcome
		status   string
	}{
		"dead": {
			row:      failureTerminalProjection(token, finishedAt, "dead", "failed", "permanent", 8),
			evidence: terminalFailureEvidenceRow(token, "failed", "dead", "permanent", "runner", "stored error", finishedAt, 8),
			outcome:  queue.FailDead, status: "failed",
		},
		"canceled": {
			row:      failureTerminalProjection(token, finishedAt, "done", "canceled", "canceled", 8),
			evidence: terminalFailureEvidenceRow(token, "canceled", "done", "canceled", "canceled", "canceled", finishedAt, 8),
			outcome:  queue.FailCanceled, status: "canceled",
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			script := failureScript(test.row)
			script.terminalEvidence = [][][]driver.Value{{test.evidence}}
			failer, closeDB := newScriptFailer(t, script)
			defer closeDB()

			result, err := failer.Fail(context.Background(), token, queue.Failure{Class: queue.FailurePermanent, Code: "different", Message: "different"})
			if err != nil || result.Outcome != test.outcome || string(result.Job.Status) != test.status {
				t.Fatalf("result=%+v error=%v", result, err)
			}
			if queries := script.Queries(); len(queries) != 2 || !strings.Contains(queries[1], "jsonb_build_object") {
				t.Fatalf("queries = %v", queries)
			}
			if transactions := strings.Join(script.Transactions(), ","); transactions != "begin,rollback" {
				t.Fatalf("transactions = %s", transactions)
			}
		})
	}
}

func TestFailRejectsPreHeartbeatTokenAfterTerminalOutcome(t *testing.T) {
	finishedAt := time.Date(2026, 8, 25, 17, 40, 0, 0, time.UTC)
	oldToken := failureToken(finishedAt.Add(time.Minute))
	row := failureTerminalProjection(oldToken, finishedAt, "dead", "failed", "permanent", 8)
	row[11] = oldToken.ExpiresAt.Add(time.Minute)
	script := failureScript(row)
	failer, closeDB := newScriptFailer(t, script)
	defer closeDB()

	_, err := failer.Fail(context.Background(), oldToken, queue.Failure{Class: queue.FailurePermanent, Code: "runner"})
	if !errors.Is(err, queue.ErrTerminal) {
		t.Fatalf("error = %v, want ErrTerminal", err)
	}
	if len(script.Queries()) != 1 {
		t.Fatalf("stale retry queried evidence: %v", script.Queries())
	}
}

func TestFailReturnsStableLeaseOutcomesWithoutWriting(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 17, 40, 0, 0, time.UTC)
	token := failureToken(backendNow.Add(time.Minute))
	stale := failureLeasedRow(token, backendNow, nil, 1, 3, 1)
	stale[1], stale[8] = "worker-b", "worker-b"
	expired := failureLeasedRow(token, token.ExpiresAt, nil, 1, 3, 1)
	requeued := []driver.Value{"retry_wait", nil, int64(token.Generation), nil, nil, int64(1), int64(3), int64(token.Generation), token.Owner, backendNow, "retryable", token.ExpiresAt, "queued", int64(1), backendNow}
	tests := map[string]struct {
		row     []driver.Value
		failure queue.Failure
		want    error
	}{
		"cancel blocks retry": {failureLeasedRow(token, backendNow, backendNow.Add(-time.Second), 1, 3, 1), queue.Failure{Class: queue.FailureRetryable, Code: "busy"}, queue.ErrCancelRequested},
		"stale owner":         {stale, queue.Failure{Class: queue.FailurePermanent, Code: "runner"}, queue.ErrLeaseLost},
		"expired":             {expired, queue.Failure{Class: queue.FailurePermanent, Code: "runner"}, queue.ErrLeaseLost},
		"requeued":            {requeued, queue.Failure{Class: queue.FailurePermanent, Code: "runner"}, queue.ErrLeaseLost},
		"missing":             {nil, queue.Failure{Class: queue.FailurePermanent, Code: "runner"}, queue.ErrLeaseLost},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			script := failureScript(test.row)
			failer, closeDB := newScriptFailer(t, script)
			defer closeDB()
			_, err := failer.Fail(context.Background(), token, test.failure)
			if !errors.Is(err, test.want) {
				t.Fatalf("error = %v, want %v", err, test.want)
			}
			if len(script.Queries()) != 1 {
				t.Fatalf("lease outcome made extra queries: %v", script.Queries())
			}
			assertRolledBackWithoutCommit(t, script)
		})
	}
}

func TestFailRejectsIncompatibleProjectionAndCounters(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 17, 40, 0, 0, time.UTC)
	token := failureToken(backendNow.Add(time.Minute))
	missingAudit := failureLeasedRow(token, backendNow, nil, 1, 3, 1)
	missingAudit[7], missingAudit[8] = nil, nil
	finishedAudit := failureLeasedRow(token, backendNow, nil, 1, 3, 1)
	finishedAudit[9], finishedAudit[10], finishedAudit[11] = backendNow, "permanent", token.ExpiresAt
	tests := map[string]struct {
		row     []driver.Value
		counter [][]driver.Value
	}{
		"missing audit":      {row: missingAudit},
		"finished audit":     {row: finishedAudit},
		"attempt over limit": {row: failureLeasedRow(token, backendNow, nil, 4, 3, 1)},
		"missing counter":    {row: failureLeasedRow(token, backendNow, nil, 1, 3, 1), counter: [][]driver.Value{}},
		"zero leased":        {row: failureLeasedRow(token, backendNow, nil, 1, 3, 1), counter: [][]driver.Value{{int64(0), int64(0), int64(0), int64(0)}}},
		"negative waiting":   {row: failureLeasedRow(token, backendNow, nil, 1, 3, 1), counter: [][]driver.Value{{int64(-1), int64(1), int64(0), int64(0)}}},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			script := failureScript(test.row)
			if test.counter != nil {
				script.failureCounter = test.counter
			}
			failer, closeDB := newScriptFailer(t, script)
			defer closeDB()
			_, err := failer.Fail(context.Background(), token, queue.Failure{Class: queue.FailurePermanent, Code: "runner"})
			if !errors.Is(err, queue.ErrSchemaIncompatible) {
				t.Fatalf("error = %v, want ErrSchemaIncompatible", err)
			}
			assertRolledBackWithoutCommit(t, script)
		})
	}
}

func TestFailClassifiesFailuresAndConfirmsAmbiguousCommits(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 17, 40, 0, 0, time.UTC)
	token := failureToken(backendNow.Add(time.Minute))
	t.Run("database failures", func(t *testing.T) {
		tests := map[string]func(*databaseScript){
			"begin":            func(script *databaseScript) { script.beginErr = errors.New("offline") },
			"lease":            func(script *databaseScript) { script.failureLeaseErr = errors.New("offline") },
			"counter":          func(script *databaseScript) { script.failureCounterErr = errors.New("offline") },
			"retry mutation":   func(script *databaseScript) { script.retryMutationErr = errors.New("offline") },
			"missing mutation": func(script *databaseScript) { script.retryMutations = nil },
		}
		for name, mutate := range tests {
			t.Run(name, func(t *testing.T) {
				script := failureScript(failureLeasedRow(token, backendNow, nil, 1, 3, 7))
				script.retryMutations = [][][]driver.Value{{failureJobRow(token.JobID, "queued", "retry", nil, 7)}}
				mutate(script)
				failer, closeDB := newScriptFailer(t, script)
				defer closeDB()
				_, err := failer.Fail(context.Background(), token, queue.Failure{Class: queue.FailureRetryable, Code: "busy", Message: "retry"})
				if !errors.Is(err, queue.ErrBackendUnavailable) {
					t.Fatalf("error = %v, want ErrBackendUnavailable", err)
				}
			})
		}
	})

	t.Run("terminal database failures", func(t *testing.T) {
		tests := map[string]func(*databaseScript){
			"mutation query":   func(script *databaseScript) { script.terminalMutationErr = errors.New("offline") },
			"missing mutation": func(script *databaseScript) { script.terminalMutations = nil },
		}
		for name, mutate := range tests {
			t.Run(name, func(t *testing.T) {
				script := failureScript(failureLeasedRow(token, backendNow, nil, 1, 3, 7))
				script.terminalMutations = [][][]driver.Value{{failureJobRow(token.JobID, "failed", "runner stopped", &backendNow, 8)}}
				mutate(script)
				failer, closeDB := newScriptFailer(t, script)
				defer closeDB()
				_, err := failer.Fail(context.Background(), token, queue.Failure{Class: queue.FailurePermanent, Code: "runner", Message: "runner stopped"})
				if !errors.Is(err, queue.ErrBackendUnavailable) {
					t.Fatalf("error = %v, want ErrBackendUnavailable", err)
				}
			})
		}
	})

	t.Run("retry confirmed", func(t *testing.T) {
		retryAt := backendNow.Add(5 * time.Second)
		script := failureScript(failureLeasedRow(token, backendNow, nil, 1, 3, 7))
		script.retryMutations = [][][]driver.Value{{failureJobRow(token.JobID, "queued", "retry", nil, 7)}}
		script.commitErr = errors.New("connection lost")
		script.retryEvidence = [][][]driver.Value{{retryEvidenceRow(token, "busy", "retry", backendNow, retryAt, 7)}}
		failer, closeDB := newScriptFailer(t, script)
		defer closeDB()
		result, err := failer.Fail(context.Background(), token, queue.Failure{Class: queue.FailureRetryable, Code: "busy", Message: "retry", RetryAt: retryAt})
		if err != nil || result.Outcome != queue.FailRetried {
			t.Fatalf("result=%+v error=%v", result, err)
		}
	})

	t.Run("dead confirmed", func(t *testing.T) {
		script := failureScript(failureLeasedRow(token, backendNow, nil, 1, 3, 7))
		script.terminalMutations = [][][]driver.Value{{failureJobRow(token.JobID, "failed", "runner stopped", &backendNow, 8)}}
		script.commitErr = errors.New("connection lost")
		script.terminalEvidence = [][][]driver.Value{{terminalFailureEvidenceRow(token, "failed", "dead", "permanent", "runner", "runner stopped", backendNow, 8)}}
		failer, closeDB := newScriptFailer(t, script)
		defer closeDB()
		result, err := failer.Fail(context.Background(), token, queue.Failure{Class: queue.FailurePermanent, Code: "runner", Message: "runner stopped"})
		if err != nil || result.Outcome != queue.FailDead {
			t.Fatalf("result=%+v error=%v", result, err)
		}
	})

	t.Run("terminal unconfirmed", func(t *testing.T) {
		script := failureScript(failureLeasedRow(token, backendNow, nil, 1, 3, 7))
		script.terminalMutations = [][][]driver.Value{{failureJobRow(token.JobID, "failed", "runner stopped", &backendNow, 8)}}
		script.commitErr = errors.New("connection lost")
		script.terminalEvidence = [][][]driver.Value{{terminalFailureEvidenceRow(token, "failed", "dead", "permanent", "runner", "different", backendNow, 8)}}
		failer, closeDB := newScriptFailer(t, script)
		defer closeDB()
		_, err := failer.Fail(context.Background(), token, queue.Failure{Class: queue.FailurePermanent, Code: "runner", Message: "runner stopped"})
		if !errors.Is(err, queue.ErrBackendUnavailable) {
			t.Fatalf("error = %v, want ErrBackendUnavailable", err)
		}
	})
}

func TestFailNormalizesAndValidatesInput(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 17, 40, 0, 0, time.UTC)
	validToken := failureToken(backendNow.Add(time.Minute))
	invalidUTF8 := string([]byte{0xff})
	tests := []struct {
		token   queue.LeaseToken
		failure queue.Failure
	}{
		{token: queue.LeaseToken{Owner: validToken.Owner, Generation: validToken.Generation, ExpiresAt: validToken.ExpiresAt}, failure: queue.Failure{Class: queue.FailurePermanent}},
		{token: queue.LeaseToken{JobID: validToken.JobID, Owner: " ", Generation: validToken.Generation, ExpiresAt: validToken.ExpiresAt}, failure: queue.Failure{Class: queue.FailurePermanent}},
		{token: queue.LeaseToken{JobID: validToken.JobID, Owner: validToken.Owner, Generation: math.MaxInt64 + 1, ExpiresAt: validToken.ExpiresAt}, failure: queue.Failure{Class: queue.FailurePermanent}},
		{token: validToken, failure: queue.Failure{Class: "unknown"}},
		{token: validToken, failure: queue.Failure{Class: queue.FailurePermanent, Code: strings.Repeat("x", 129)}},
		{token: validToken, failure: queue.Failure{Class: queue.FailurePermanent, Message: invalidUTF8}},
	}
	for _, test := range tests {
		script := compatibleScript()
		failer, closeDB := newScriptFailer(t, script)
		if _, err := failer.Fail(context.Background(), test.token, test.failure); err == nil {
			t.Fatal("expected validation error")
		}
		if len(script.Transactions()) != 0 {
			t.Fatal("invalid input opened a transaction")
		}
		closeDB()
	}

	longMessage := strings.Repeat("界", 400)
	script := failureScript(failureLeasedRow(validToken, backendNow, nil, 1, 3, 1))
	script.terminalMutations = [][][]driver.Value{{failureJobRow(validToken.JobID, "failed", truncateUTF8(longMessage, 1024), &backendNow, 2)}}
	failer, closeDB := newScriptFailer(t, script)
	defer closeDB()
	result, err := failer.Fail(context.Background(), validToken, queue.Failure{Class: queue.FailurePermanent, Message: longMessage})
	if err != nil || !strings.HasPrefix(result.Job.Error, "界") || len(result.Job.Error) > 1024 {
		t.Fatalf("result=%+v error=%v", result, err)
	}
}

func TestNewFailerRejectsNilDatabase(t *testing.T) {
	if _, err := NewFailer(nil); err == nil {
		t.Fatal("expected nil database error")
	}
}

func newScriptFailer(t *testing.T, script *databaseScript) (*Failer, func()) {
	t.Helper()
	db := sql.OpenDB(scriptConnector{script: script})
	failer, err := NewFailer(db)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	return failer, func() { _ = db.Close() }
}

func failureScript(row []driver.Value) *databaseScript {
	script := compatibleScript()
	if row != nil {
		script.failureLeases = [][][]driver.Value{{row}}
	}
	return script
}

func failureToken(expiresAt time.Time) queue.LeaseToken {
	return queue.LeaseToken{JobID: "fedcba9876543210fedcba9876543210", Owner: "worker-f", Generation: 6, ExpiresAt: expiresAt}
}

func failureLeasedRow(token queue.LeaseToken, backendNow time.Time, cancelAt any, attempt, maxAttempts, eventCount int64) []driver.Value {
	return []driver.Value{
		"leased", token.Owner, int64(token.Generation), token.ExpiresAt, cancelAt, attempt, maxAttempts,
		int64(token.Generation), token.Owner, nil, nil, nil, "running", eventCount, backendNow,
	}
}

func failureTerminalProjection(token queue.LeaseToken, finishedAt time.Time, state, status, attemptOutcome string, eventCount int64) []driver.Value {
	return []driver.Value{
		state, nil, int64(token.Generation), nil, nil, int64(2), int64(3),
		int64(token.Generation), token.Owner, finishedAt, attemptOutcome, token.ExpiresAt,
		status, eventCount, finishedAt,
	}
}

func failureJobRow(jobID, status, message string, finishedAt *time.Time, eventCount int64) []driver.Value {
	createdAt := time.Date(2026, 8, 25, 17, 30, 0, 0, time.UTC)
	var started any
	var finished any
	if finishedAt != nil {
		started = createdAt.Add(time.Second)
		finished = *finishedAt
	}
	return []driver.Value{jobID, status, "prompt", "gpt-test", "workspace-write", nil, "request-hash", createdAt, started, finished, "", message, eventCount}
}

func retryEvidenceRow(token queue.LeaseToken, code, message string, finishedAt, retryAt time.Time, eventCount int64) []driver.Value {
	job := failureJobRow(token.JobID, "queued", message, nil, eventCount)
	return append(job,
		"retry_wait", nil, int64(token.Generation), nil, nil, int64(1), retryAt, code,
		int64(token.Generation), token.Owner, finishedAt, "retryable", code, token.ExpiresAt,
	)
}

func terminalFailureEvidenceRow(token queue.LeaseToken, status, state, attemptOutcome, code, message string, finishedAt time.Time, eventCount int64) []driver.Value {
	job := failureJobRow(token.JobID, status, message, &finishedAt, eventCount)
	row := append(job,
		state, nil, int64(token.Generation), nil, nil, int64(2), code,
		int64(token.Generation), token.Owner, finishedAt, attemptOutcome, code, token.ExpiresAt,
		eventCount, "terminal", true, int64(2), int64(token.Generation), finishedAt,
	)
	if status == "failed" {
		return append(row, int64(token.Generation), int64(2), attemptOutcome, code, message, finishedAt)
	}
	return append(row, nil, nil, nil, nil, nil, nil)
}
