package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"

	queue "github.com/zfusx/hecaton/internal/store"
)

func TestRecoverExpiredCommitsMixedBoundedBatch(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 18, 30, 0, 0, time.UTC)
	retryToken := recoveryToken("11111111111111111111111111111111", "worker-r", 4, backendNow.Add(-3*time.Second))
	cancelToken := recoveryToken("22222222222222222222222222222222", "worker-c", 7, backendNow.Add(-2*time.Second))
	deadToken := recoveryToken("33333333333333333333333333333333", "worker-d", 9, backendNow.Add(-time.Second))

	script := compatibleScript()
	script.recoveryCandidates = [][]driver.Value{
		recoveryCandidateRow(retryToken, backendNow, nil, 1, 3, 7),
		recoveryCandidateRow(cancelToken, backendNow, backendNow.Add(-time.Minute), 2, 3, 4),
		recoveryCandidateRow(deadToken, backendNow, nil, 2, 2, 8),
	}
	script.failureCounter = [][]driver.Value{{int64(5), int64(3), int64(2), int64(4)}}
	script.retryMutations = [][][]driver.Value{{failureJobRow(retryToken.JobID, "queued", expiredRetryMessage, nil, 7)}}
	script.terminalMutations = [][][]driver.Value{
		{failureJobRow(cancelToken.JobID, "canceled", expiredCancellationMessage, &backendNow, 5)},
		{failureJobRow(deadToken.JobID, "failed", expiredDeadMessage, &backendNow, 9)},
	}
	recoverer, closeDB := newScriptRecoverer(t, script)
	defer closeDB()

	summary, err := recoverer.RecoverExpired(context.Background(), 3)
	if err != nil {
		t.Fatal(err)
	}
	if summary != (queue.RecoverySummary{Retried: 1, Canceled: 1, Dead: 1}) {
		t.Fatalf("summary = %+v", summary)
	}

	queries := script.Queries()
	if len(queries) != 5 {
		t.Fatalf("query count = %d, want 5", len(queries))
	}
	for _, fragment := range []string{
		"WITH recovery_clock AS MATERIALIZED", "clock_timestamp()", "ORDER BY entries.lease_expires_at, entries.job_id",
		"LIMIT $1", "FOR UPDATE OF entries, jobs SKIP LOCKED",
	} {
		if !strings.Contains(queries[0], fragment) {
			t.Errorf("selection does not contain %q", fragment)
		}
	}
	for _, fragment := range []string{
		"entries.lease_expires_at <= $5", "outcome = 'retryable'", "failure_code = $8",
		"queue_state = 'retry_wait'", "available_at = $5", "lease_owner = NULL",
		"waiting = counters.waiting + 1", "leased = counters.leased - 1", "retry_wait = counters.retry_wait + 1",
	} {
		if !strings.Contains(queries[2], fragment) {
			t.Errorf("retry mutation does not contain %q", fragment)
		}
	}
	for _, index := range []int{3, 4} {
		for _, fragment := range []string{
			"entries.lease_expires_at <= $5", "INSERT INTO hecaton.events", "final_lease_expires_at = $4",
			"lease_owner = NULL", "INSERT INTO hecaton.dead_letters", "leased = counters.leased - 1",
		} {
			if !strings.Contains(queries[index], fragment) {
				t.Errorf("terminal mutation %d does not contain %q", index, fragment)
			}
		}
	}
	if transactions := strings.Join(script.Transactions(), ","); transactions != "begin,commit" {
		t.Fatalf("transactions = %s", transactions)
	}
}

func TestRecoverExpiredEmptyBatchDoesNotCommit(t *testing.T) {
	script := compatibleScript()
	recoverer, closeDB := newScriptRecoverer(t, script)
	defer closeDB()

	summary, err := recoverer.RecoverExpired(context.Background(), 8)
	if err != nil {
		t.Fatal(err)
	}
	if summary != (queue.RecoverySummary{}) {
		t.Fatalf("summary = %+v", summary)
	}
	if queries := script.Queries(); len(queries) != 1 {
		t.Fatalf("queries = %d, want selection only", len(queries))
	}
	if transactions := strings.Join(script.Transactions(), ","); transactions != "begin,rollback" {
		t.Fatalf("transactions = %s", transactions)
	}
}

func TestRecoverExpiredRejectsInvalidProjectionAndCounter(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 18, 30, 0, 0, time.UTC)
	token := recoveryToken("11111111111111111111111111111111", "worker-r", 4, backendNow.Add(-time.Second))
	tests := map[string]struct {
		row      []driver.Value
		counter  [][]driver.Value
		wantType error
	}{
		"unexpired candidate": {
			row:     recoveryCandidateRow(recoveryToken(token.JobID, token.Owner, token.Generation, backendNow.Add(time.Second)), backendNow, nil, 1, 3, 0),
			counter: [][]driver.Value{{int64(0), int64(1), int64(0), int64(0)}}, wantType: queue.ErrSchemaIncompatible,
		},
		"missing attempt audit": {
			row: func() []driver.Value {
				row := recoveryCandidateRow(token, backendNow, nil, 1, 3, 0)
				row[8] = nil
				return row
			}(),
			counter: [][]driver.Value{{int64(0), int64(1), int64(0), int64(0)}}, wantType: queue.ErrSchemaIncompatible,
		},
		"leased counter below batch": {
			row:     recoveryCandidateRow(token, backendNow, nil, 1, 3, 0),
			counter: [][]driver.Value{{int64(0), int64(0), int64(0), int64(0)}}, wantType: queue.ErrSchemaIncompatible,
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			script := compatibleScript()
			script.recoveryCandidates = [][]driver.Value{test.row}
			script.failureCounter = test.counter
			recoverer, closeDB := newScriptRecoverer(t, script)
			defer closeDB()

			_, err := recoverer.RecoverExpired(context.Background(), 1)
			if !errors.Is(err, test.wantType) {
				t.Fatalf("error = %v, want %v", err, test.wantType)
			}
			if transactions := strings.Join(script.Transactions(), ","); transactions != "begin,rollback" {
				t.Fatalf("transactions = %s", transactions)
			}
		})
	}
}

func TestRecoverExpiredRollsBackDatabaseFailures(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 18, 30, 0, 0, time.UTC)
	token := recoveryToken("11111111111111111111111111111111", "worker-r", 4, backendNow.Add(-time.Second))
	tests := map[string]func(*databaseScript){
		"selection": func(script *databaseScript) { script.recoveryErr = errors.New("offline") },
		"counter": func(script *databaseScript) {
			script.recoveryCandidates = [][]driver.Value{recoveryCandidateRow(token, backendNow, nil, 1, 3, 0)}
			script.failureCounterErr = errors.New("counter unavailable")
		},
		"retry mutation": func(script *databaseScript) {
			script.recoveryCandidates = [][]driver.Value{recoveryCandidateRow(token, backendNow, nil, 1, 3, 0)}
			script.failureCounter = [][]driver.Value{{int64(0), int64(1), int64(0), int64(0)}}
			script.retryMutationErr = errors.New("write failed")
		},
	}
	for name, setup := range tests {
		t.Run(name, func(t *testing.T) {
			script := compatibleScript()
			setup(script)
			recoverer, closeDB := newScriptRecoverer(t, script)
			defer closeDB()

			_, err := recoverer.RecoverExpired(context.Background(), 1)
			if !errors.Is(err, queue.ErrBackendUnavailable) {
				t.Fatalf("error = %v, want backend unavailable", err)
			}
			if transactions := strings.Join(script.Transactions(), ","); transactions != "begin,rollback" {
				t.Fatalf("transactions = %s", transactions)
			}
		})
	}
}

func TestRecoverExpiredConfirmsAmbiguousMixedCommit(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 18, 30, 0, 0, time.UTC)
	retryToken := recoveryToken("11111111111111111111111111111111", "worker-r", 4, backendNow.Add(-2*time.Second))
	deadToken := recoveryToken("22222222222222222222222222222222", "worker-d", 7, backendNow.Add(-time.Second))
	script := compatibleScript()
	script.recoveryCandidates = [][]driver.Value{
		recoveryCandidateRow(retryToken, backendNow, nil, 1, 3, 7),
		recoveryCandidateRow(deadToken, backendNow, nil, 2, 2, 8),
	}
	script.failureCounter = [][]driver.Value{{int64(2), int64(2), int64(1), int64(4)}}
	script.retryMutations = [][][]driver.Value{{failureJobRow(retryToken.JobID, "queued", expiredRetryMessage, nil, 7)}}
	script.terminalMutations = [][][]driver.Value{{failureJobRow(deadToken.JobID, "failed", expiredDeadMessage, &backendNow, 9)}}
	script.commitErr = errors.New("connection lost after commit")
	script.retryEvidence = [][][]driver.Value{{retryEvidenceRow(retryToken, expiredFailureCode, expiredRetryMessage, backendNow, backendNow, 7)}}
	script.terminalEvidence = [][][]driver.Value{{terminalFailureEvidenceRow(deadToken, "failed", "dead", "retryable", expiredFailureCode, expiredDeadMessage, backendNow, 9)}}
	recoverer, closeDB := newScriptRecoverer(t, script)
	defer closeDB()

	summary, err := recoverer.RecoverExpired(context.Background(), 2)
	if err != nil {
		t.Fatal(err)
	}
	if summary != (queue.RecoverySummary{Retried: 1, Dead: 1}) {
		t.Fatalf("summary = %+v", summary)
	}
	if queries := script.Queries(); len(queries) != 6 {
		t.Fatalf("query count = %d, want 6 including evidence", len(queries))
	}
}

func TestRecoverExpiredAmbiguousCommitWithoutEvidenceIsUnavailable(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 18, 30, 0, 0, time.UTC)
	token := recoveryToken("11111111111111111111111111111111", "worker-r", 4, backendNow.Add(-time.Second))
	script := compatibleScript()
	script.recoveryCandidates = [][]driver.Value{recoveryCandidateRow(token, backendNow, nil, 1, 3, 0)}
	script.failureCounter = [][]driver.Value{{int64(0), int64(1), int64(0), int64(0)}}
	script.retryMutations = [][][]driver.Value{{failureJobRow(token.JobID, "queued", expiredRetryMessage, nil, 0)}}
	script.commitErr = errors.New("ambiguous")
	recoverer, closeDB := newScriptRecoverer(t, script)
	defer closeDB()

	_, err := recoverer.RecoverExpired(context.Background(), 1)
	if !errors.Is(err, queue.ErrBackendUnavailable) {
		t.Fatalf("error = %v, want backend unavailable", err)
	}
}

func TestRecoverExpiredValidatesInputAndCancellation(t *testing.T) {
	for _, limit := range []int{-1, 0, maxClaimBatch + 1} {
		script := compatibleScript()
		recoverer, closeDB := newScriptRecoverer(t, script)
		if _, err := recoverer.RecoverExpired(context.Background(), limit); err == nil {
			t.Fatalf("limit %d: expected validation error", limit)
		}
		if len(script.Transactions()) != 0 {
			t.Fatalf("limit %d opened a transaction", limit)
		}
		closeDB()
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	script := compatibleScript()
	recoverer, closeDB := newScriptRecoverer(t, script)
	defer closeDB()
	if _, err := recoverer.RecoverExpired(ctx, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context canceled", err)
	}
}

func TestNewRecovererRejectsNilDatabase(t *testing.T) {
	if _, err := NewRecoverer(nil); err == nil {
		t.Fatal("expected nil database error")
	}
}

func newScriptRecoverer(t *testing.T, script *databaseScript) (*Recoverer, func()) {
	t.Helper()
	db := sql.OpenDB(scriptConnector{script: script})
	recoverer, err := NewRecoverer(db)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	return recoverer, func() { _ = db.Close() }
}

func recoveryToken(jobID, owner string, generation uint64, expiresAt time.Time) queue.LeaseToken {
	return queue.LeaseToken{JobID: jobID, Owner: owner, Generation: generation, ExpiresAt: expiresAt}
}

func recoveryCandidateRow(token queue.LeaseToken, backendNow time.Time, cancelAt any, attempt, maxAttempts, eventCount int64) []driver.Value {
	return append([]driver.Value{token.JobID}, failureLeasedRow(token, backendNow, cancelAt, int64(attempt), int64(maxAttempts), eventCount)...)
}
