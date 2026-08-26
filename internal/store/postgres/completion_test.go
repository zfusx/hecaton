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

func TestCompleteCommitsFencedTerminalStateAndAudit(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 17, 10, 0, 0, time.UTC)
	token := completionToken(backendNow.Add(time.Minute))
	script := completionScript(completionLeasedRow(token, backendNow, nil, 7))
	script.completionCounter = [][]driver.Value{{int64(3)}}
	script.completionMutations = [][][]driver.Value{{completionJobRow(token.JobID, "succeeded", "answer", backendNow, 8)}}
	completer, closeDB := newScriptCompleter(t, script)
	defer closeDB()

	job, err := completer.Complete(context.Background(), token, queue.Completion{Result: "answer"})
	if err != nil {
		t.Fatal(err)
	}
	if job.ID != token.JobID || job.Status != "succeeded" || job.Result != "answer" || job.EventCount != 8 || job.FinishedAt == nil || !job.FinishedAt.Equal(backendNow) {
		t.Fatalf("job = %+v", job)
	}

	queries := script.Queries()
	if len(queries) != 3 {
		t.Fatalf("query count = %d, want 3", len(queries))
	}
	if strings.Count(queries[0], "clock_timestamp()") != 1 || !strings.Contains(queries[0], "final_lease_expires_at") || !strings.Contains(queries[0], "FOR UPDATE OF entries, jobs") {
		t.Fatalf("lease projection query = %s", queries[0])
	}
	if !strings.Contains(queries[1], "SELECT leased") || !strings.Contains(queries[1], "FOR UPDATE") {
		t.Fatalf("counter query = %s", queries[1])
	}
	for _, fragment := range []string{
		"WITH authoritative_lease AS MATERIALIZED", "entries.lease_owner = $2", "entries.lease_generation = $3",
		"entries.lease_expires_at = $4", "entries.cancel_requested_at IS NULL", "attempts.final_lease_expires_at IS NULL",
		"INSERT INTO hecaton.events", "'terminal'", "$10::jsonb", "outcome = 'succeeded'", "final_lease_expires_at = $4",
		"status = 'succeeded'", "queue_state = 'done'", "lease_owner = NULL", "lease_expires_at = NULL",
		"leased = counters.leased - 1", "counters.leased = $11", "CROSS JOIN updated_counter",
	} {
		if !strings.Contains(queries[2], fragment) {
			t.Errorf("completion mutation does not contain %q", fragment)
		}
	}
	if executions := script.Executions(); len(executions) != 0 {
		t.Fatalf("completion unexpectedly used separate executions: %v", executions)
	}
	if transactions := strings.Join(script.Transactions(), ","); transactions != "begin,commit" {
		t.Fatalf("transactions = %s", transactions)
	}
}

func TestCompleteReturnsExactIdempotentOutcomeWithoutWriting(t *testing.T) {
	finishedAt := time.Date(2026, 8, 25, 17, 10, 0, 0, time.UTC)
	token := completionToken(finishedAt.Add(time.Minute))
	script := completionScript(completionDoneRow(token, finishedAt, token.ExpiresAt))
	script.completionEvidence = [][][]driver.Value{{completionEvidenceRow(token, "original answer", finishedAt, 8)}}
	completer, closeDB := newScriptCompleter(t, script)
	defer closeDB()

	job, err := completer.Complete(context.Background(), token, queue.Completion{Result: "different retry payload"})
	if err != nil {
		t.Fatal(err)
	}
	if job.Result != "original answer" || job.EventCount != 8 {
		t.Fatalf("job = %+v", job)
	}
	if queries := script.Queries(); len(queries) != 2 || !strings.Contains(queries[1], "terminal_data_matches") {
		t.Fatalf("queries = %v", queries)
	}
	if transactions := strings.Join(script.Transactions(), ","); transactions != "begin,rollback" {
		t.Fatalf("transactions = %s", transactions)
	}
}

func TestCompleteRejectsPreHeartbeatTokenAfterTerminalOutcome(t *testing.T) {
	finishedAt := time.Date(2026, 8, 25, 17, 10, 0, 0, time.UTC)
	oldToken := completionToken(finishedAt.Add(time.Minute))
	finalExpiry := oldToken.ExpiresAt.Add(time.Minute)
	script := completionScript(completionDoneRow(oldToken, finishedAt, finalExpiry))
	completer, closeDB := newScriptCompleter(t, script)
	defer closeDB()

	_, err := completer.Complete(context.Background(), oldToken, queue.Completion{Result: "answer"})
	if !errors.Is(err, queue.ErrTerminal) {
		t.Fatalf("error = %v, want ErrTerminal", err)
	}
	if len(script.Queries()) != 1 {
		t.Fatalf("stale terminal retry queried evidence: %v", script.Queries())
	}
	assertRolledBackWithoutCommit(t, script)
}

func TestCompleteReturnsStableLeaseOutcomesWithoutWriting(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 17, 10, 0, 0, time.UTC)
	token := completionToken(backendNow.Add(time.Minute))
	staleOwner := completionLeasedRow(token, backendNow, nil, 1)
	staleOwner[1], staleOwner[7] = "worker-b", "worker-b"
	staleGeneration := completionLeasedRow(token, backendNow, nil, 1)
	staleGeneration[2], staleGeneration[6] = int64(token.Generation+1), int64(token.Generation+1)
	staleExpiry := completionLeasedRow(token, backendNow, nil, 1)
	staleExpiry[3] = token.ExpiresAt.Add(time.Second)
	expired := completionLeasedRow(token, token.ExpiresAt, nil, 1)
	retryWaiting := []driver.Value{"retry_wait", nil, int64(token.Generation), nil, nil, int64(2), nil, nil, nil, nil, nil, "queued", int64(1), backendNow}
	dead := []driver.Value{"dead", nil, int64(token.Generation), nil, nil, int64(2), int64(token.Generation), token.Owner, backendNow, "failed", token.ExpiresAt, "failed", int64(2), backendNow}
	canceled := []driver.Value{"done", nil, int64(token.Generation), nil, nil, int64(2), int64(token.Generation), token.Owner, backendNow, "canceled", token.ExpiresAt, "canceled", int64(2), backendNow}
	tests := map[string]struct {
		row  []driver.Value
		want error
	}{
		"cancel requested": {completionLeasedRow(token, backendNow, backendNow.Add(-time.Second), 1), queue.ErrCancelRequested},
		"stale owner":      {staleOwner, queue.ErrLeaseLost},
		"stale generation": {staleGeneration, queue.ErrLeaseLost},
		"stale expiry":     {staleExpiry, queue.ErrLeaseLost},
		"expired":          {expired, queue.ErrLeaseLost},
		"requeued":         {retryWaiting, queue.ErrLeaseLost},
		"missing":          {nil, queue.ErrLeaseLost},
		"dead":             {dead, queue.ErrTerminal},
		"canceled":         {canceled, queue.ErrTerminal},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			script := completionScript(test.row)
			completer, closeDB := newScriptCompleter(t, script)
			defer closeDB()

			_, err := completer.Complete(context.Background(), token, queue.Completion{Result: "answer"})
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

func TestCompleteRejectsIncompatibleProjectionAndCounter(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 17, 10, 0, 0, time.UTC)
	token := completionToken(backendNow.Add(time.Minute))
	missingAudit := completionLeasedRow(token, backendNow, nil, 1)
	missingAudit[6], missingAudit[7] = nil, nil
	finalizedAudit := completionLeasedRow(token, backendNow, nil, 1)
	finalizedAudit[8], finalizedAudit[9], finalizedAudit[10] = backendNow, "succeeded", token.ExpiresAt
	missingFinalExpiry := completionDoneRow(token, backendNow, token.ExpiresAt)
	missingFinalExpiry[10] = nil
	exhausted := completionLeasedRow(token, backendNow, nil, math.MaxInt64)
	tests := map[string]struct {
		row     []driver.Value
		counter [][]driver.Value
	}{
		"missing attempt audit": {row: missingAudit},
		"premature final audit": {row: finalizedAudit},
		"missing final expiry":  {row: missingFinalExpiry},
		"sequence exhausted":    {row: exhausted},
		"missing counter":       {row: completionLeasedRow(token, backendNow, nil, 1), counter: [][]driver.Value{}},
		"zero leased counter":   {row: completionLeasedRow(token, backendNow, nil, 1), counter: [][]driver.Value{{int64(0)}}},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			script := completionScript(test.row)
			if test.counter != nil {
				script.completionCounter = test.counter
			}
			completer, closeDB := newScriptCompleter(t, script)
			defer closeDB()

			_, err := completer.Complete(context.Background(), token, queue.Completion{Result: "answer"})
			if !errors.Is(err, queue.ErrSchemaIncompatible) {
				t.Fatalf("error = %v, want ErrSchemaIncompatible", err)
			}
			assertRolledBackWithoutCommit(t, script)
		})
	}
}

func TestCompleteClassifiesFailuresAndConfirmsAmbiguousCommit(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 17, 10, 0, 0, time.UTC)
	token := completionToken(backendNow.Add(time.Minute))
	tests := map[string]func(*databaseScript){
		"begin":          func(script *databaseScript) { script.beginErr = errors.New("offline") },
		"lease query":    func(script *databaseScript) { script.completionLeaseErr = errors.New("offline") },
		"counter query":  func(script *databaseScript) { script.completionCounterErr = errors.New("offline") },
		"mutation query": func(script *databaseScript) { script.completionMutationErr = errors.New("offline") },
		"zero mutation":  func(script *databaseScript) { script.completionMutations = nil },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			script := completionScript(completionLeasedRow(token, backendNow, nil, 7))
			script.completionMutations = [][][]driver.Value{{completionJobRow(token.JobID, "succeeded", "answer", backendNow, 8)}}
			mutate(script)
			completer, closeDB := newScriptCompleter(t, script)
			defer closeDB()

			_, err := completer.Complete(context.Background(), token, queue.Completion{Result: "answer"})
			if !errors.Is(err, queue.ErrBackendUnavailable) {
				t.Fatalf("error = %v, want ErrBackendUnavailable", err)
			}
		})
	}

	t.Run("confirmed", func(t *testing.T) {
		script := completionScript(completionLeasedRow(token, backendNow, nil, 7))
		script.completionMutations = [][][]driver.Value{{completionJobRow(token.JobID, "succeeded", "answer", backendNow, 8)}}
		script.commitErr = errors.New("connection lost during commit")
		script.completionEvidence = [][][]driver.Value{{completionEvidenceRow(token, "answer", backendNow, 8)}}
		completer, closeDB := newScriptCompleter(t, script)
		defer closeDB()

		job, err := completer.Complete(context.Background(), token, queue.Completion{Result: "answer"})
		if err != nil || job.Result != "answer" {
			t.Fatalf("job=%+v error=%v", job, err)
		}
	})

	t.Run("unconfirmed", func(t *testing.T) {
		script := completionScript(completionLeasedRow(token, backendNow, nil, 7))
		script.completionMutations = [][][]driver.Value{{completionJobRow(token.JobID, "succeeded", "answer", backendNow, 8)}}
		script.commitErr = errors.New("connection lost during commit")
		script.completionEvidence = [][][]driver.Value{{completionEvidenceRow(token, "other answer", backendNow, 8)}}
		completer, closeDB := newScriptCompleter(t, script)
		defer closeDB()

		_, err := completer.Complete(context.Background(), token, queue.Completion{Result: "answer"})
		if !errors.Is(err, queue.ErrBackendUnavailable) {
			t.Fatalf("error = %v, want ErrBackendUnavailable", err)
		}
	})
}

func TestCompleteRejectsInvalidInputBeforeTransaction(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 17, 10, 0, 0, time.UTC)
	validToken := completionToken(backendNow.Add(time.Minute))
	invalidUTF8 := string([]byte{0xff})
	tokens := []queue.LeaseToken{
		{Owner: validToken.Owner, Generation: validToken.Generation, ExpiresAt: validToken.ExpiresAt},
		{JobID: validToken.JobID, Owner: " ", Generation: validToken.Generation, ExpiresAt: validToken.ExpiresAt},
		{JobID: validToken.JobID, Owner: validToken.Owner, ExpiresAt: validToken.ExpiresAt},
		{JobID: validToken.JobID, Owner: validToken.Owner, Generation: math.MaxInt64 + 1, ExpiresAt: validToken.ExpiresAt},
		{JobID: validToken.JobID, Owner: validToken.Owner, Generation: validToken.Generation},
	}
	for _, token := range tokens {
		script := compatibleScript()
		completer, closeDB := newScriptCompleter(t, script)
		if _, err := completer.Complete(context.Background(), token, queue.Completion{Result: "answer"}); err == nil {
			t.Fatal("expected token validation error")
		}
		if len(script.Transactions()) != 0 {
			t.Fatal("invalid token opened a transaction")
		}
		closeDB()
	}

	script := compatibleScript()
	completer, closeDB := newScriptCompleter(t, script)
	if _, err := completer.Complete(context.Background(), validToken, queue.Completion{Result: invalidUTF8}); err == nil {
		t.Fatal("expected UTF-8 validation error")
	}
	closeDB()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	script = compatibleScript()
	completer, closeDB = newScriptCompleter(t, script)
	defer closeDB()
	if _, err := completer.Complete(ctx, validToken, queue.Completion{Result: "answer"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}

func TestNewCompleterRejectsNilDatabase(t *testing.T) {
	if _, err := NewCompleter(nil); err == nil {
		t.Fatal("expected nil database error")
	}
}

func newScriptCompleter(t *testing.T, script *databaseScript) (*Completer, func()) {
	t.Helper()
	db := sql.OpenDB(scriptConnector{script: script})
	completer, err := NewCompleter(db)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	return completer, func() { _ = db.Close() }
}

func completionScript(row []driver.Value) *databaseScript {
	script := compatibleScript()
	if row != nil {
		script.completionLeases = [][][]driver.Value{{row}}
	}
	return script
}

func completionToken(expiresAt time.Time) queue.LeaseToken {
	return queue.LeaseToken{
		JobID:      "0123456789abcdef0123456789abcdef",
		Owner:      "worker-a",
		Generation: 5,
		ExpiresAt:  expiresAt,
	}
}

func completionLeasedRow(token queue.LeaseToken, backendNow time.Time, cancelAt any, eventCount int64) []driver.Value {
	return []driver.Value{
		"leased", token.Owner, int64(token.Generation), token.ExpiresAt, cancelAt, int64(2),
		int64(token.Generation), token.Owner, nil, nil, nil,
		"running", eventCount, backendNow,
	}
}

func completionDoneRow(token queue.LeaseToken, finishedAt, finalExpiry time.Time) []driver.Value {
	return []driver.Value{
		"done", nil, int64(token.Generation), nil, nil, int64(2),
		int64(token.Generation), token.Owner, finishedAt, "succeeded", finalExpiry,
		"succeeded", int64(8), finishedAt,
	}
}

func completionJobRow(jobID, status, result string, finishedAt time.Time, eventCount int64) []driver.Value {
	return []driver.Value{
		jobID, status, "prompt", "gpt-test", "workspace-write", nil, "request-hash",
		finishedAt.Add(-time.Minute), finishedAt.Add(-30 * time.Second), finishedAt,
		result, "", eventCount,
	}
}

func completionEvidenceRow(token queue.LeaseToken, result string, finishedAt time.Time, eventCount int64) []driver.Value {
	job := completionJobRow(token.JobID, "succeeded", result, finishedAt, eventCount)
	return append(job,
		"done", nil, int64(token.Generation), nil, nil, int64(2),
		int64(token.Generation), token.Owner, finishedAt, "succeeded", token.ExpiresAt,
		eventCount, "terminal", true, int64(2), int64(token.Generation), finishedAt,
	)
}
