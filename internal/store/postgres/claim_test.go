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

func TestClaimCommitsDeterministicFencedBatch(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 15, 15, 0, 0, time.UTC)
	leaseExpiresAt := backendNow.Add(90 * time.Second)
	firstID := "0123456789abcdef0123456789abcdef"
	secondID := "fedcba9876543210fedcba9876543210"
	script := compatibleScript()
	script.claimCandidates = [][]driver.Value{
		{backendNow, leaseExpiresAt, firstID, "available", int64(0), int64(4)},
		{backendNow, leaseExpiresAt, secondID, "retry_wait", int64(1), int64(9)},
	}
	script.claimJobs = [][][]driver.Value{
		claimedJobRow(firstID, backendNow),
		claimedJobRow(secondID, backendNow),
	}
	claimer, closeDB := newScriptClaimer(t, script)
	defer closeDB()

	claims, err := claimer.Claim(context.Background(), "worker-a", 2, 90*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(claims) != 2 {
		t.Fatalf("claim count = %d, want 2", len(claims))
	}
	if claims[0].Job.ID != firstID || claims[0].Attempt != 1 || claims[0].Token.Generation != 5 {
		t.Fatalf("first claim = %+v", claims[0])
	}
	if claims[1].Job.ID != secondID || claims[1].Attempt != 2 || claims[1].Token.Generation != 10 {
		t.Fatalf("second claim = %+v", claims[1])
	}
	for _, claim := range claims {
		if claim.Token.Owner != "worker-a" || !claim.Token.ExpiresAt.Equal(leaseExpiresAt) {
			t.Fatalf("claim token = %+v", claim.Token)
		}
	}

	queries := script.Queries()
	if len(queries) != 3 {
		t.Fatalf("query count = %d, want 3", len(queries))
	}
	selection := queries[0]
	for _, fragment := range []string{
		"clock_timestamp()",
		"ORDER BY entries.available_at, entries.created_at, entries.job_id",
		"FOR UPDATE OF entries SKIP LOCKED",
		"entries.attempt < entries.max_attempts",
		"interval '1 microsecond'",
	} {
		if !strings.Contains(selection, fragment) {
			t.Errorf("claim selection does not contain %q", fragment)
		}
	}

	executions := script.Executions()
	if len(executions) != 5 {
		t.Fatalf("execution count = %d, want 5", len(executions))
	}
	wantFragments := []string{
		"UPDATE hecaton.queue_entries",
		"INSERT INTO hecaton.attempts",
		"UPDATE hecaton.queue_entries",
		"INSERT INTO hecaton.attempts",
		"waiting = waiting - $2",
	}
	for index, fragment := range wantFragments {
		if !strings.Contains(executions[index], fragment) {
			t.Errorf("execution %d does not contain %q", index, fragment)
		}
	}
	if transactions := script.Transactions(); strings.Join(transactions, ",") != "begin,commit" {
		t.Fatalf("transactions = %v", transactions)
	}
}

func TestClaimReturnsEmptyBatchWithoutWrites(t *testing.T) {
	script := compatibleScript()
	claimer, closeDB := newScriptClaimer(t, script)
	defer closeDB()

	claims, err := claimer.Claim(context.Background(), "worker-a", 4, time.Minute)
	if err != nil || len(claims) != 0 {
		t.Fatalf("claims=%+v error=%v", claims, err)
	}
	if len(script.Executions()) != 0 {
		t.Fatal("empty claim executed a write")
	}
	assertRolledBackWithoutCommit(t, script)
}

func TestClaimRollsBackEveryPartialWriteFailure(t *testing.T) {
	tests := map[string]struct {
		mutate func(*databaseScript)
		want   error
	}{
		"lease update": {
			mutate: func(script *databaseScript) { script.claimEntryErr = errors.New("offline") },
			want:   queue.ErrBackendUnavailable,
		},
		"lease row count": {
			mutate: func(script *databaseScript) { script.claimEntryRows = 0 },
			want:   queue.ErrBackendUnavailable,
		},
		"job update": {
			mutate: func(script *databaseScript) { script.claimJobErr = errors.New("offline") },
			want:   queue.ErrBackendUnavailable,
		},
		"job row missing": {
			mutate: func(script *databaseScript) { script.claimJobs = nil },
			want:   queue.ErrSchemaIncompatible,
		},
		"attempt audit": {
			mutate: func(script *databaseScript) { script.attemptErr = errors.New("offline") },
			want:   queue.ErrBackendUnavailable,
		},
		"attempt row count": {
			mutate: func(script *databaseScript) { script.attemptRows = 0 },
			want:   queue.ErrBackendUnavailable,
		},
		"counter update": {
			mutate: func(script *databaseScript) { script.claimCounterErr = errors.New("offline") },
			want:   queue.ErrBackendUnavailable,
		},
		"counter row count": {
			mutate: func(script *databaseScript) { script.claimCounterRows = 0 },
			want:   queue.ErrBackendUnavailable,
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			script := oneCandidateScript()
			test.mutate(script)
			claimer, closeDB := newScriptClaimer(t, script)
			defer closeDB()

			_, err := claimer.Claim(context.Background(), "worker-a", 1, time.Minute)
			if !errors.Is(err, test.want) {
				t.Fatalf("error = %v, want %v", err, test.want)
			}
			assertRolledBackWithoutCommit(t, script)
		})
	}
}

func TestClaimRejectsInvalidCandidateProjection(t *testing.T) {
	backendNow := time.Date(2026, 8, 25, 15, 15, 0, 0, time.UTC)
	tests := map[string][][]driver.Value{
		"unknown state":        {{backendNow, backendNow.Add(time.Minute), "job", "done", int64(0), int64(0)}},
		"attempt exhausted":    {{backendNow, backendNow.Add(time.Minute), "job", "available", int64(math.MaxInt32), int64(0)}},
		"generation exhausted": {{backendNow, backendNow.Add(time.Minute), "job", "available", int64(0), int64(math.MaxInt64)}},
		"invalid expiry":       {{backendNow, backendNow, "job", "available", int64(0), int64(0)}},
		"inconsistent clock": {
			{backendNow, backendNow.Add(time.Minute), "job-a", "available", int64(0), int64(0)},
			{backendNow.Add(time.Second), backendNow.Add(time.Minute), "job-b", "available", int64(0), int64(0)},
		},
	}
	for name, candidates := range tests {
		t.Run(name, func(t *testing.T) {
			script := compatibleScript()
			script.claimCandidates = candidates
			claimer, closeDB := newScriptClaimer(t, script)
			defer closeDB()

			_, err := claimer.Claim(context.Background(), "worker-a", len(candidates), time.Minute)
			if !errors.Is(err, queue.ErrSchemaIncompatible) {
				t.Fatalf("error = %v, want ErrSchemaIncompatible", err)
			}
			assertRolledBackWithoutCommit(t, script)
		})
	}
}

func TestClaimClassifiesSetupFailures(t *testing.T) {
	tests := map[string]func(*databaseScript){
		"begin":     func(script *databaseScript) { script.beginErr = errors.New("offline") },
		"selection": func(script *databaseScript) { script.claimErr = errors.New("offline") },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			script := compatibleScript()
			mutate(script)
			claimer, closeDB := newScriptClaimer(t, script)
			defer closeDB()

			_, err := claimer.Claim(context.Background(), "worker-a", 1, time.Minute)
			if !errors.Is(err, queue.ErrBackendUnavailable) {
				t.Fatalf("error = %v, want ErrBackendUnavailable", err)
			}
		})
	}
}

func TestClaimConfirmsAmbiguousCommitByFencedToken(t *testing.T) {
	script := oneCandidateScript()
	script.commitErr = errors.New("connection lost during commit")
	leaseExpiresAt := script.claimCandidates[0][1].(time.Time)
	script.confirmations = [][][]driver.Value{{{
		"leased", "worker-a", int64(5), leaseExpiresAt, int64(1),
	}}}
	claimer, closeDB := newScriptClaimer(t, script)
	defer closeDB()

	claims, err := claimer.Claim(context.Background(), "worker-a", 1, time.Minute)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claims=%+v error=%v", claims, err)
	}
	if transactions := script.Transactions(); strings.Join(transactions, ",") != "begin,commit" {
		t.Fatalf("transactions = %v", transactions)
	}
}

func TestClaimReturnsBackendErrorWhenCommitCannotBeConfirmed(t *testing.T) {
	script := oneCandidateScript()
	script.commitErr = errors.New("connection lost during commit")
	script.confirmations = [][][]driver.Value{nil}
	claimer, closeDB := newScriptClaimer(t, script)
	defer closeDB()

	_, err := claimer.Claim(context.Background(), "worker-a", 1, time.Minute)
	if !errors.Is(err, queue.ErrBackendUnavailable) {
		t.Fatalf("error = %v, want ErrBackendUnavailable", err)
	}
}

func TestClaimRejectsInvalidInputBeforeTransaction(t *testing.T) {
	tests := []struct {
		owner     string
		freeSlots int
		lease     time.Duration
	}{
		{owner: "", freeSlots: 1, lease: time.Second},
		{owner: "   ", freeSlots: 1, lease: time.Second},
		{owner: "worker", freeSlots: 0, lease: time.Second},
		{owner: "worker", freeSlots: maxClaimBatch + 1, lease: time.Second},
		{owner: "worker", freeSlots: 1, lease: 0},
	}
	for _, test := range tests {
		script := compatibleScript()
		claimer, closeDB := newScriptClaimer(t, script)
		if _, err := claimer.Claim(context.Background(), test.owner, test.freeSlots, test.lease); err == nil {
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
	claimer, closeDB := newScriptClaimer(t, script)
	defer closeDB()
	if _, err := claimer.Claim(ctx, "worker", 1, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}

func TestNewClaimerRejectsNilDatabase(t *testing.T) {
	if _, err := NewClaimer(nil); err == nil {
		t.Fatal("expected nil database error")
	}
}

func newScriptClaimer(t *testing.T, script *databaseScript) (*Claimer, func()) {
	t.Helper()
	db := sql.OpenDB(scriptConnector{script: script})
	claimer, err := NewClaimer(db)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	return claimer, func() { _ = db.Close() }
}

func oneCandidateScript() *databaseScript {
	backendNow := time.Date(2026, 8, 25, 15, 15, 0, 0, time.UTC)
	jobID := "0123456789abcdef0123456789abcdef"
	script := compatibleScript()
	script.claimCandidates = [][]driver.Value{{
		backendNow, backendNow.Add(time.Minute), jobID, "available", int64(0), int64(4),
	}}
	script.claimJobs = [][][]driver.Value{claimedJobRow(jobID, backendNow)}
	return script
}

func claimedJobRow(jobID string, backendNow time.Time) [][]driver.Value {
	return [][]driver.Value{{
		jobID,
		"running",
		"prompt",
		"model",
		"read-only",
		nil,
		"hash",
		backendNow.Add(-time.Minute),
		backendNow,
		nil,
		"",
		"",
		int64(0),
	}}
}
