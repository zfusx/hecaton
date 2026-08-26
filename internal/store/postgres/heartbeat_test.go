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

func TestHeartbeatCommitsFullyFencedRenewal(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 15, 50, 0, 0, time.UTC)
	renewedExpiresAt := backendNow.Add(90 * time.Second)
	script := heartbeatScript(backendNow, renewedExpiresAt)
	heartbeater, closeDB := newScriptHeartbeater(t, script)
	defer closeDB()

	token := heartbeatToken(backendNow.Add(30 * time.Second))
	renewed, err := heartbeater.Heartbeat(context.Background(), token, 90*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if renewed.JobID != token.JobID || renewed.Owner != token.Owner || renewed.Generation != token.Generation {
		t.Fatalf("renewed token changed identity: %+v", renewed)
	}
	if !renewed.ExpiresAt.Equal(renewedExpiresAt) {
		t.Fatalf("renewed expiry = %s, want %s", renewed.ExpiresAt, renewedExpiresAt)
	}

	queries := script.Queries()
	if len(queries) != 1 || strings.Count(queries[0], "clock_timestamp()") != 1 || !strings.Contains(queries[0], "interval '1 microsecond'") {
		t.Fatalf("heartbeat clock query = %v", queries)
	}
	executions := script.Executions()
	if len(executions) != 1 {
		t.Fatalf("execution count = %d, want 1", len(executions))
	}
	for _, fragment := range []string{
		"jobs.status = 'running'",
		"entries.lease_owner = $2",
		"entries.lease_generation = $3",
		"entries.lease_expires_at = $4",
		"entries.queue_state = 'leased'",
		"entries.cancel_requested_at IS NULL",
		"entries.lease_expires_at > $6",
	} {
		if !strings.Contains(executions[0], fragment) {
			t.Errorf("heartbeat update does not contain %q", fragment)
		}
	}
	if transactions := script.Transactions(); strings.Join(transactions, ",") != "begin,commit" {
		t.Fatalf("transactions = %v", transactions)
	}
}

func TestHeartbeatResolvesConditionalMiss(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 15, 50, 0, 0, time.UTC)
	token := heartbeatToken(backendNow.Add(30 * time.Second))
	cancelAt := backendNow.Add(-time.Second)
	tests := map[string]struct {
		row  []driver.Value
		want error
	}{
		"cancel requested": {
			row:  leaseStateRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt, cancelAt, "running"),
			want: queue.ErrCancelRequested,
		},
		"completed": {
			row:  leaseStateRow("done", nil, int64(token.Generation), nil, nil, "succeeded"),
			want: queue.ErrTerminal,
		},
		"canceled": {
			row:  leaseStateRow("done", nil, int64(token.Generation), nil, cancelAt, "canceled"),
			want: queue.ErrTerminal,
		},
		"dead": {
			row:  leaseStateRow("dead", nil, int64(token.Generation), nil, nil, "failed"),
			want: queue.ErrTerminal,
		},
		"stale owner": {
			row:  leaseStateRow("leased", "worker-b", int64(token.Generation), token.ExpiresAt, nil, "running"),
			want: queue.ErrLeaseLost,
		},
		"stale generation": {
			row:  leaseStateRow("leased", token.Owner, int64(token.Generation+1), token.ExpiresAt, nil, "running"),
			want: queue.ErrLeaseLost,
		},
		"stale expiry": {
			row:  leaseStateRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt.Add(time.Second), nil, "running"),
			want: queue.ErrLeaseLost,
		},
		"matching token after conditional miss": {
			row:  leaseStateRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt, nil, "running"),
			want: queue.ErrLeaseLost,
		},
		"requeued": {
			row:  leaseStateRow("retry_wait", nil, int64(token.Generation), nil, nil, "queued"),
			want: queue.ErrLeaseLost,
		},
		"missing": {
			row:  nil,
			want: queue.ErrLeaseLost,
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			script := heartbeatScript(backendNow, backendNow.Add(time.Minute))
			script.heartbeatRows = 0
			if test.row != nil {
				script.leaseStates = [][][]driver.Value{{test.row}}
			}
			heartbeater, closeDB := newScriptHeartbeater(t, script)
			defer closeDB()

			_, err := heartbeater.Heartbeat(context.Background(), token, time.Minute)
			if !errors.Is(err, test.want) {
				t.Fatalf("error = %v, want %v", err, test.want)
			}
			assertRolledBackWithoutCommit(t, script)
			if queries := script.Queries(); len(queries) != 2 || !strings.Contains(queries[1], "FOR UPDATE OF entries") {
				t.Fatalf("resolution queries = %v", queries)
			}
		})
	}
}

func TestHeartbeatRejectsIncompatibleLeaseProjection(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 15, 50, 0, 0, time.UTC)
	token := heartbeatToken(backendNow.Add(30 * time.Second))
	tests := map[string][]driver.Value{
		"unknown queue state":   leaseStateRow("unknown", nil, int64(1), nil, nil, "queued"),
		"done running job":      leaseStateRow("done", nil, int64(1), nil, nil, "running"),
		"done with lease owner": leaseStateRow("done", "worker", int64(1), token.ExpiresAt, nil, "succeeded"),
		"dead queued job":       leaseStateRow("dead", nil, int64(1), nil, nil, "queued"),
		"waiting with owner":    leaseStateRow("available", "worker", int64(1), nil, nil, "queued"),
		"leased queued job":     leaseStateRow("leased", token.Owner, int64(token.Generation), token.ExpiresAt, nil, "queued"),
		"leased missing owner":  leaseStateRow("leased", nil, int64(token.Generation), token.ExpiresAt, nil, "running"),
		"negative generation":   leaseStateRow("leased", token.Owner, int64(-1), token.ExpiresAt, nil, "running"),
	}
	for name, row := range tests {
		t.Run(name, func(t *testing.T) {
			script := heartbeatScript(backendNow, backendNow.Add(time.Minute))
			script.heartbeatRows = 0
			script.leaseStates = [][][]driver.Value{{row}}
			heartbeater, closeDB := newScriptHeartbeater(t, script)
			defer closeDB()

			_, err := heartbeater.Heartbeat(context.Background(), token, time.Minute)
			if !errors.Is(err, queue.ErrSchemaIncompatible) {
				t.Fatalf("error = %v, want ErrSchemaIncompatible", err)
			}
			assertRolledBackWithoutCommit(t, script)
		})
	}
}

func TestHeartbeatClassifiesTransactionFailures(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 15, 50, 0, 0, time.UTC)
	tests := map[string]func(*databaseScript){
		"begin":                 func(script *databaseScript) { script.beginErr = errors.New("offline") },
		"clock query":           func(script *databaseScript) { script.heartbeatClockErr = errors.New("offline") },
		"renewal update":        func(script *databaseScript) { script.heartbeatErr = errors.New("offline") },
		"multiple renewal rows": func(script *databaseScript) { script.heartbeatRows = 2 },
		"resolution query": func(script *databaseScript) {
			script.heartbeatRows = 0
			script.leaseStateErr = errors.New("offline")
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			script := heartbeatScript(backendNow, backendNow.Add(time.Minute))
			mutate(script)
			heartbeater, closeDB := newScriptHeartbeater(t, script)
			defer closeDB()

			_, err := heartbeater.Heartbeat(context.Background(), heartbeatToken(backendNow.Add(30*time.Second)), time.Minute)
			if !errors.Is(err, queue.ErrBackendUnavailable) {
				t.Fatalf("error = %v, want ErrBackendUnavailable", err)
			}
		})
	}
}

func TestHeartbeatRejectsInvalidClockProjection(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 15, 50, 0, 0, time.UTC)
	script := heartbeatScript(backendNow, backendNow)
	heartbeater, closeDB := newScriptHeartbeater(t, script)
	defer closeDB()

	_, err := heartbeater.Heartbeat(context.Background(), heartbeatToken(backendNow.Add(time.Minute)), time.Minute)
	if !errors.Is(err, queue.ErrSchemaIncompatible) {
		t.Fatalf("error = %v, want ErrSchemaIncompatible", err)
	}
	assertRolledBackWithoutCommit(t, script)
}

func TestHeartbeatConfirmsAmbiguousCommitByRenewedToken(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 15, 50, 0, 0, time.UTC)
	renewedExpiresAt := backendNow.Add(time.Minute)
	token := heartbeatToken(backendNow.Add(30 * time.Second))
	script := heartbeatScript(backendNow, renewedExpiresAt)
	script.commitErr = errors.New("connection lost during commit")
	script.leaseStates = [][][]driver.Value{{leaseStateRow(
		"leased", token.Owner, int64(token.Generation), renewedExpiresAt, nil, "running",
	)}}
	heartbeater, closeDB := newScriptHeartbeater(t, script)
	defer closeDB()

	renewed, err := heartbeater.Heartbeat(context.Background(), token, time.Minute)
	if err != nil || !renewed.ExpiresAt.Equal(renewedExpiresAt) {
		t.Fatalf("renewed=%+v error=%v", renewed, err)
	}
	if transactions := script.Transactions(); strings.Join(transactions, ",") != "begin,commit" {
		t.Fatalf("transactions = %v", transactions)
	}
}

func TestHeartbeatReturnsBackendErrorWhenCommitCannotBeConfirmed(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 15, 50, 0, 0, time.UTC)
	script := heartbeatScript(backendNow, backendNow.Add(time.Minute))
	script.commitErr = errors.New("connection lost during commit")
	script.leaseStates = [][][]driver.Value{nil}
	heartbeater, closeDB := newScriptHeartbeater(t, script)
	defer closeDB()

	_, err := heartbeater.Heartbeat(context.Background(), heartbeatToken(backendNow.Add(30*time.Second)), time.Minute)
	if !errors.Is(err, queue.ErrBackendUnavailable) {
		t.Fatalf("error = %v, want ErrBackendUnavailable", err)
	}
}

func TestHeartbeatRejectsInvalidInputBeforeTransaction(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 15, 50, 0, 0, time.UTC)
	valid := heartbeatToken(backendNow.Add(time.Minute))
	tests := []struct {
		token queue.LeaseToken
		lease time.Duration
	}{
		{token: queue.LeaseToken{Owner: valid.Owner, Generation: valid.Generation, ExpiresAt: valid.ExpiresAt}, lease: time.Second},
		{token: queue.LeaseToken{JobID: valid.JobID, Owner: " ", Generation: valid.Generation, ExpiresAt: valid.ExpiresAt}, lease: time.Second},
		{token: queue.LeaseToken{JobID: valid.JobID, Owner: valid.Owner, ExpiresAt: valid.ExpiresAt}, lease: time.Second},
		{token: queue.LeaseToken{JobID: valid.JobID, Owner: valid.Owner, Generation: math.MaxInt64 + 1, ExpiresAt: valid.ExpiresAt}, lease: time.Second},
		{token: queue.LeaseToken{JobID: valid.JobID, Owner: valid.Owner, Generation: valid.Generation}, lease: time.Second},
		{token: valid, lease: 0},
	}
	for _, test := range tests {
		script := compatibleScript()
		heartbeater, closeDB := newScriptHeartbeater(t, script)
		if _, err := heartbeater.Heartbeat(context.Background(), test.token, test.lease); err == nil {
			t.Fatal("expected validation error")
		}
		if len(script.Transactions()) != 0 {
			t.Fatal("invalid input opened a transaction")
		}
		closeDB()
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	script := compatibleScript()
	heartbeater, closeDB := newScriptHeartbeater(t, script)
	defer closeDB()
	if _, err := heartbeater.Heartbeat(ctx, valid, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}

func TestNewHeartbeaterRejectsNilDatabase(t *testing.T) {
	if _, err := NewHeartbeater(nil); err == nil {
		t.Fatal("expected nil database error")
	}
}

func newScriptHeartbeater(t *testing.T, script *databaseScript) (*Heartbeater, func()) {
	t.Helper()
	db := sql.OpenDB(scriptConnector{script: script})
	heartbeater, err := NewHeartbeater(db)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	return heartbeater, func() { _ = db.Close() }
}

func heartbeatScript(backendNow, renewedExpiresAt time.Time) *databaseScript {
	script := compatibleScript()
	script.heartbeatClock = [][]driver.Value{{backendNow, renewedExpiresAt}}
	return script
}

func heartbeatToken(expiresAt time.Time) queue.LeaseToken {
	return queue.LeaseToken{
		JobID:      "0123456789abcdef0123456789abcdef",
		Owner:      "worker-a",
		Generation: 5,
		ExpiresAt:  expiresAt,
	}
}

func leaseStateRow(state string, owner any, generation int64, expiresAt any, cancelAt any, status string) []driver.Value {
	return []driver.Value{state, owner, generation, expiresAt, cancelAt, status}
}
