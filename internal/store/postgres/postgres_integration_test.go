package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
	queue "github.com/zfusx/hecaton/internal/store"
)

// TestPostgresDisposableMultiReplica is skipped in ordinary fake-only runs.
// The operator supplies only a path to a mode-0400 credential projected for a
// disposable loopback PostgreSQL database whose reviewed migration is applied.
func TestPostgresDisposableMultiReplica(t *testing.T) {
	credentialFile := os.Getenv("HECATON_POSTGRES_TEST_DSN_FILE")
	if credentialFile == "" {
		t.Skip("HECATON_POSTGRES_TEST_DSN_FILE is not set")
	}
	clearAmbientPostgresVariables(t)
	options := DefaultRuntimeOptions(credentialFile, 12)
	options.AllowInsecureLoopback = true
	options.ConnectTimeout = 2 * time.Second
	options.ProbeTimeout = 3 * time.Second

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	runtimeA, err := OpenRuntime(ctx, options)
	if err != nil {
		t.Fatalf("open runtime A: %v", err)
	}
	defer func() { _ = runtimeA.Close() }()
	runtimeB, err := OpenRuntime(ctx, options)
	if err != nil {
		t.Fatalf("open runtime B: %v", err)
	}
	defer func() { _ = runtimeB.Close() }()

	t.Run("global admission disjoint claims fencing and event order", func(t *testing.T) {
		resetPostgresIntegrationState(t, runtimeA)
		const capacity = 10
		var inserted atomic.Int64
		var full atomic.Int64
		errorsCh := make(chan error, 32)
		var submitters sync.WaitGroup
		for index := 0; index < 32; index++ {
			submitters.Add(1)
			go func(index int) {
				defer submitters.Done()
				store := runtimeA.Store()
				if index%2 == 1 {
					store = runtimeB.Store()
				}
				_, created, submitErr := store.Enqueue(ctx, postgresIntegrationRequest(fmt.Sprintf("admission-%02d", index), 2), queue.Admission{WaitingCapacity: capacity})
				switch {
				case submitErr == nil && created:
					inserted.Add(1)
				case errors.Is(submitErr, queue.ErrQueueFull):
					full.Add(1)
				default:
					errorsCh <- fmt.Errorf("enqueue %d: created=%t: %w", index, created, submitErr)
				}
			}(index)
		}
		submitters.Wait()
		close(errorsCh)
		for submitErr := range errorsCh {
			t.Error(submitErr)
		}
		if inserted.Load() != capacity || full.Load() != 32-capacity {
			t.Fatalf("admission inserted=%d full=%d, want %d/%d", inserted.Load(), full.Load(), capacity, 32-capacity)
		}

		claimsCh := make(chan []queue.Claim, 2)
		claimErrors := make(chan error, 2)
		start := make(chan struct{})
		var claimers sync.WaitGroup
		for _, replica := range []struct {
			owner string
			store *Store
		}{{"replica-a", runtimeA.Store()}, {"replica-b", runtimeB.Store()}} {
			claimers.Add(1)
			go func(owner string, store *Store) {
				defer claimers.Done()
				<-start
				claims, claimErr := store.Claim(ctx, owner, capacity, 3*time.Second)
				if claimErr != nil {
					claimErrors <- claimErr
					return
				}
				claimsCh <- claims
			}(replica.owner, replica.store)
		}
		close(start)
		claimers.Wait()
		close(claimsCh)
		close(claimErrors)
		for claimErr := range claimErrors {
			t.Fatalf("concurrent claim: %v", claimErr)
		}
		claims := make([]queue.Claim, 0, capacity)
		for batch := range claimsCh {
			claims = append(claims, batch...)
		}
		if len(claims) != capacity {
			t.Fatalf("claimed %d jobs, want %d", len(claims), capacity)
		}
		seen := make(map[string]struct{}, capacity)
		for _, claim := range claims {
			if _, duplicate := seen[claim.Job.ID]; duplicate {
				t.Fatalf("job %s claimed twice", claim.Job.ID)
			}
			seen[claim.Job.ID] = struct{}{}
		}

		sort.Slice(claims, func(i, j int) bool { return claims[i].Job.ID < claims[j].Job.ID })
		for index, claim := range claims {
			ownerStore := runtimeA.Store()
			if claim.Token.Owner == "replica-b" {
				ownerStore = runtimeB.Store()
			}
			token := claim.Token
			if index == 0 {
				renewed, heartbeatErr := ownerStore.Heartbeat(ctx, token, 3*time.Second)
				if heartbeatErr != nil {
					t.Fatalf("heartbeat: %v", heartbeatErr)
				}
				if _, staleErr := ownerStore.AppendEvent(ctx, token, queue.EventInput{Type: "fake", Data: json.RawMessage(`{"step":"stale"}`)}); !errors.Is(staleErr, queue.ErrLeaseLost) {
					t.Fatalf("pre-heartbeat token error = %v, want ErrLeaseLost", staleErr)
				}
				token = renewed
			}
			if _, appendErr := ownerStore.AppendEvent(ctx, token, queue.EventInput{Type: "fake", Data: json.RawMessage(`{"step":"run"}`)}); appendErr != nil {
				t.Fatalf("append event for %s: %v", claim.Job.ID, appendErr)
			}
			job, completeErr := ownerStore.Complete(ctx, token, queue.Completion{Result: "fake-result"})
			if completeErr != nil || job.Status != domain.StatusSucceeded {
				t.Fatalf("complete %s: status=%s error=%v", claim.Job.ID, job.Status, completeErr)
			}
			events, readErr := runtimeB.Store().EventsAfter(ctx, claim.Job.ID, 0)
			if readErr != nil || len(events) != 2 || events[0].Seq != 1 || events[1].Seq != 2 || events[1].Type != "terminal" {
				t.Fatalf("events for %s = %+v, error=%v", claim.Job.ID, events, readErr)
			}
		}
		stats, err := runtimeA.Store().Stats(ctx)
		if err != nil || stats.Waiting != 0 || stats.Leased != 0 || stats.RetryWaiting != 0 || stats.Dead != 0 {
			t.Fatalf("drained stats = %+v, error=%v", stats, err)
		}
	})

	t.Run("cross replica retry and dead letter", func(t *testing.T) {
		resetPostgresIntegrationState(t, runtimeA)
		request := postgresIntegrationRequest("retry-dead", 2)
		if _, created, err := runtimeA.Store().Enqueue(ctx, request, queue.Admission{WaitingCapacity: 4}); err != nil || !created {
			t.Fatalf("enqueue retry job: created=%t error=%v", created, err)
		}
		first := requireSinglePostgresClaim(t, ctx, runtimeA.Store(), "replica-a", time.Second)
		retry, err := runtimeA.Store().Fail(ctx, first.Token, queue.Failure{Class: queue.FailureRetryable, Code: "fake_retry", Message: "retry on another replica"})
		if err != nil || retry.Outcome != queue.FailRetried {
			t.Fatalf("retry outcome=%s error=%v", retry.Outcome, err)
		}
		second := requireSinglePostgresClaim(t, ctx, runtimeB.Store(), "replica-b", 2*time.Second)
		if second.Token.Generation <= first.Token.Generation || second.Attempt != 2 {
			t.Fatalf("second claim token=%+v attempt=%d", second.Token, second.Attempt)
		}
		if _, staleErr := runtimeA.Store().Complete(ctx, first.Token, queue.Completion{Result: "stale"}); !errors.Is(staleErr, queue.ErrLeaseLost) {
			t.Fatalf("stale completion error = %v, want ErrLeaseLost", staleErr)
		}
		dead, err := runtimeB.Store().Fail(ctx, second.Token, queue.Failure{Class: queue.FailurePermanent, Code: "fake_permanent", Message: "dead letter proof"})
		if err != nil || dead.Outcome != queue.FailDead || dead.Job.Status != domain.StatusFailed {
			t.Fatalf("dead outcome=%s status=%s error=%v", dead.Outcome, dead.Job.Status, err)
		}
		events, err := runtimeA.Store().EventsAfter(ctx, request.Job.ID, 0)
		if err != nil || len(events) != 1 || events[0].Seq != 1 || events[0].Type != "terminal" {
			t.Fatalf("dead events=%+v error=%v", events, err)
		}
		stats, err := runtimeA.Store().Stats(ctx)
		if err != nil || stats.Dead != 1 || stats.Waiting != 0 || stats.Leased != 0 || stats.RetryWaiting != 0 {
			t.Fatalf("dead stats=%+v error=%v", stats, err)
		}
	})

	t.Run("expired lease recovery fences stale worker", func(t *testing.T) {
		resetPostgresIntegrationState(t, runtimeA)
		request := postgresIntegrationRequest("recovery", 2)
		if _, created, err := runtimeA.Store().Enqueue(ctx, request, queue.Admission{WaitingCapacity: 4}); err != nil || !created {
			t.Fatalf("enqueue recovery job: created=%t error=%v", created, err)
		}
		stale := requireSinglePostgresClaim(t, ctx, runtimeA.Store(), "replica-a", 40*time.Millisecond)
		time.Sleep(80 * time.Millisecond)
		summary, err := runtimeB.Store().RecoverExpired(ctx, 8)
		if err != nil || summary.Retried != 1 || summary.Canceled != 0 || summary.Dead != 0 {
			t.Fatalf("recovery summary=%+v error=%v", summary, err)
		}
		current := requireSinglePostgresClaim(t, ctx, runtimeB.Store(), "replica-b", 2*time.Second)
		if current.Token.Generation <= stale.Token.Generation {
			t.Fatalf("reclaimed generation=%d, stale=%d", current.Token.Generation, stale.Token.Generation)
		}
		if _, staleErr := runtimeA.Store().AppendEvent(ctx, stale.Token, queue.EventInput{Type: "fake", Data: json.RawMessage(`{"step":"stale"}`)}); !errors.Is(staleErr, queue.ErrLeaseLost) {
			t.Fatalf("stale append error = %v, want ErrLeaseLost", staleErr)
		}
		job, err := runtimeB.Store().Complete(ctx, current.Token, queue.Completion{Result: "recovered"})
		if err != nil || job.Status != domain.StatusSucceeded {
			t.Fatalf("complete recovered status=%s error=%v", job.Status, err)
		}
		events, err := runtimeA.Store().EventsAfter(ctx, request.Job.ID, 0)
		if err != nil || len(events) != 1 || events[0].Seq != 1 || events[0].Type != "terminal" {
			t.Fatalf("recovered events=%+v error=%v", events, err)
		}
	})
}

func postgresIntegrationRequest(id string, maxAttempts uint32) queue.EnqueueRequest {
	digest := sha256.Sum256([]byte(id))
	jobID := fmt.Sprintf("%x", digest[:16])
	return queue.EnqueueRequest{
		Job: domain.Job{
			ID: jobID, Status: domain.StatusQueued, Prompt: "fake prompt", Model: "fake-model",
			Sandbox: "read-only", RequestHash: "hash-" + jobID,
		},
		MaxAttempts: maxAttempts,
	}
}

func requireSinglePostgresClaim(t *testing.T, ctx context.Context, store *Store, owner string, duration time.Duration) queue.Claim {
	t.Helper()
	claims, err := store.Claim(ctx, owner, 1, duration)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claim owner=%s count=%d error=%v", owner, len(claims), err)
	}
	return claims[0]
}

func resetPostgresIntegrationState(t *testing.T, runtime *Runtime) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := runtime.db.ExecContext(ctx, `
TRUNCATE TABLE hecaton.events, hecaton.dead_letters, hecaton.attempts,
    hecaton.queue_entries, hecaton.jobs;
UPDATE hecaton.queue_counters
SET waiting = 0, leased = 0, retry_wait = 0, dead = 0,
    updated_at = clock_timestamp()
WHERE queue_name = 'default';
`); err != nil {
		t.Fatalf("reset disposable PostgreSQL state: %v", err)
	}
}
