package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
)

func TestLocalQueueLeaseFencingAndEvents(t *testing.T) {
	ctx := context.Background()
	clock := time.Date(2026, 8, 25, 10, 0, 0, 0, time.UTC)
	queue := openTestLocalQueue(t, &clock, 3)
	job := testQueueJob("00000000000000000000000000000001", clock)

	created, inserted, err := queue.Enqueue(ctx, EnqueueRequest{Job: job, MaxAttempts: 3}, Admission{WaitingCapacity: 1})
	if err != nil || !inserted || created.ID != job.ID {
		t.Fatalf("enqueue = (%+v, %v, %v)", created, inserted, err)
	}
	duplicate, inserted, err := queue.Enqueue(ctx, EnqueueRequest{Job: job, MaxAttempts: 3}, Admission{WaitingCapacity: 1})
	if err != nil || inserted || duplicate.ID != job.ID {
		t.Fatalf("idempotent enqueue = (%+v, %v, %v)", duplicate, inserted, err)
	}
	second := testQueueJob("00000000000000000000000000000002", clock.Add(time.Second))
	if _, _, err := queue.Enqueue(ctx, EnqueueRequest{Job: second, MaxAttempts: 3}, Admission{WaitingCapacity: 1}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("second enqueue error = %v, want queue full", err)
	}

	claims, err := queue.Claim(ctx, "worker-a", 4, 30*time.Second)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claim = (%+v, %v)", claims, err)
	}
	first := claims[0]
	if first.Attempt != 1 || first.Token.Generation != 1 || first.Job.Status != domain.StatusRunning {
		t.Fatalf("first claim = %+v", first)
	}
	clock = clock.Add(10 * time.Second)
	renewed, err := queue.Heartbeat(ctx, first.Token, 30*time.Second)
	if err != nil || !renewed.ExpiresAt.Equal(clock.Add(30*time.Second)) {
		t.Fatalf("heartbeat = (%+v, %v)", renewed, err)
	}
	if _, err := queue.Heartbeat(ctx, first.Token, 30*time.Second); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("old token heartbeat error = %v, want lease lost", err)
	}
	event, err := queue.AppendEvent(ctx, renewed, EventInput{Type: "codex", Data: json.RawMessage(`{"type":"answer","text":"one"}`)})
	if err != nil || event.Seq != 1 {
		t.Fatalf("append event = (%+v, %v)", event, err)
	}

	clock = clock.Add(31 * time.Second)
	recovered, err := queue.RecoverExpired(ctx, 10)
	if err != nil || recovered.Retried != 1 {
		t.Fatalf("recover = (%+v, %v)", recovered, err)
	}
	reclaimed, err := queue.Claim(ctx, "worker-b", 1, 30*time.Second)
	if err != nil || len(reclaimed) != 1 {
		t.Fatalf("reclaim = (%+v, %v)", reclaimed, err)
	}
	secondClaim := reclaimed[0]
	if secondClaim.Attempt != 2 || secondClaim.Token.Generation != 2 {
		t.Fatalf("second claim = %+v", secondClaim)
	}
	assertLeaseLost(t, queue, renewed)

	event, err = queue.AppendEvent(ctx, secondClaim.Token, EventInput{Type: "codex", Data: json.RawMessage(`{"type":"answer","text":"two"}`)})
	if err != nil || event.Seq != 2 {
		t.Fatalf("append reclaimed event = (%+v, %v)", event, err)
	}
	completed, err := queue.Complete(ctx, secondClaim.Token, Completion{Result: "done"})
	if err != nil || completed.Status != domain.StatusSucceeded || completed.EventCount != 3 {
		t.Fatalf("complete = (%+v, %v)", completed, err)
	}
	repeated, err := queue.Complete(ctx, secondClaim.Token, Completion{Result: "ignored"})
	if err != nil || repeated.Result != "done" || repeated.EventCount != 3 {
		t.Fatalf("repeated complete = (%+v, %v)", repeated, err)
	}
	events, err := queue.EventsAfter(ctx, job.ID, 0)
	if err != nil || len(events) != 3 || events[0].Seq != 1 || events[1].Seq != 2 || events[2].Type != "terminal" {
		t.Fatalf("events = (%+v, %v)", events, err)
	}
}

func TestLocalQueueRetryCancellationAndDeadLetterState(t *testing.T) {
	ctx := context.Background()
	clock := time.Date(2026, 8, 25, 11, 0, 0, 0, time.UTC)
	queue := openTestLocalQueue(t, &clock, 2)

	cancelJob := testQueueJob("10000000000000000000000000000001", clock)
	mustEnqueue(t, queue, cancelJob, 2)
	claim := mustClaim(t, queue, "worker-cancel", 20*time.Second)
	canceled, err := queue.Cancel(ctx, cancelJob.ID)
	if err != nil || !canceled.Requested || canceled.Job.Status != domain.StatusRunning {
		t.Fatalf("running cancel = (%+v, %v)", canceled, err)
	}
	if _, err := queue.Heartbeat(ctx, claim.Token, 20*time.Second); !errors.Is(err, ErrCancelRequested) {
		t.Fatalf("heartbeat after cancel error = %v, want cancellation requested", err)
	}
	cancelResult, err := queue.Fail(ctx, claim.Token, Failure{Class: FailureCanceled, Code: "operator_cancel"})
	if err != nil || cancelResult.Outcome != FailCanceled || cancelResult.Job.Status != domain.StatusCanceled {
		t.Fatalf("cancel completion = (%+v, %v)", cancelResult, err)
	}

	retryJob := testQueueJob("10000000000000000000000000000002", clock.Add(time.Second))
	mustEnqueue(t, queue, retryJob, 2)
	first := mustClaim(t, queue, "worker-retry-a", 20*time.Second)
	retryAt := clock.Add(5 * time.Second)
	failed, err := queue.Fail(ctx, first.Token, Failure{Class: FailureRetryable, Code: "runner_busy", Message: "try later", RetryAt: retryAt})
	if err != nil || failed.Outcome != FailRetried || failed.Job.Status != domain.StatusQueued {
		t.Fatalf("retryable failure = (%+v, %v)", failed, err)
	}
	claims, err := queue.Claim(ctx, "worker-too-early", 1, 20*time.Second)
	if err != nil || len(claims) != 0 {
		t.Fatalf("early claim = (%+v, %v)", claims, err)
	}
	clock = retryAt
	second := mustClaim(t, queue, "worker-retry-b", 20*time.Second)
	if second.Attempt != 2 || second.Token.Generation != 2 {
		t.Fatalf("retry claim = %+v", second)
	}
	dead, err := queue.Fail(ctx, second.Token, Failure{Class: FailureRetryable, Code: "runner_busy", Message: "still unavailable"})
	if err != nil || dead.Outcome != FailDead || dead.Job.Status != domain.StatusFailed || dead.Job.EventCount != 1 {
		t.Fatalf("exhausted failure = (%+v, %v)", dead, err)
	}
	repeated, err := queue.Fail(ctx, second.Token, Failure{Class: FailureRetryable, Code: "ignored"})
	if err != nil || repeated.Job.EventCount != 1 || repeated.Outcome != FailDead {
		t.Fatalf("repeated failure = (%+v, %v)", repeated, err)
	}

	waitingJob := testQueueJob("10000000000000000000000000000003", clock.Add(time.Second))
	mustEnqueue(t, queue, waitingJob, 2)
	waitingCancel, err := queue.Cancel(ctx, waitingJob.ID)
	if err != nil || waitingCancel.Requested || waitingCancel.AlreadyTerminal || waitingCancel.Job.Status != domain.StatusCanceled {
		t.Fatalf("waiting cancel = (%+v, %v)", waitingCancel, err)
	}
	again, err := queue.Cancel(ctx, waitingJob.ID)
	if err != nil || !again.AlreadyTerminal || again.Job.EventCount != 1 {
		t.Fatalf("repeated waiting cancel = (%+v, %v)", again, err)
	}
	stats, err := queue.Stats(ctx)
	if err != nil || stats.Waiting != 0 || stats.Leased != 0 || stats.RetryWaiting != 0 || stats.Dead != 1 {
		t.Fatalf("stats = (%+v, %v)", stats, err)
	}
}

func TestOpenLocalQueueRecoversRunningJob(t *testing.T) {
	clock := time.Date(2026, 8, 25, 12, 0, 0, 0, time.UTC)
	fileStore, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	started := clock.Add(-time.Minute)
	job := testQueueJob("20000000000000000000000000000001", clock.Add(-time.Hour))
	job.Status = domain.StatusRunning
	job.StartedAt = &started
	if _, _, err := fileStore.Create(job); err != nil {
		t.Fatal(err)
	}
	queue, err := OpenLocalQueueStore(fileStore, LocalQueueOptions{DefaultMaxAttempts: 3, Now: func() time.Time { return clock }})
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := queue.Get(context.Background(), job.ID)
	if err != nil || recovered.Status != domain.StatusQueued || recovered.StartedAt != nil {
		t.Fatalf("recovered job = (%+v, %v)", recovered, err)
	}
	claim := mustClaim(t, queue, "worker-after-restart", 30*time.Second)
	if claim.Attempt != 1 || claim.Token.Generation != 1 {
		t.Fatalf("recovered claim = %+v", claim)
	}
}

func assertLeaseLost(t *testing.T, queue *LocalQueueStore, stale LeaseToken) {
	t.Helper()
	ctx := context.Background()
	if _, err := queue.Heartbeat(ctx, stale, time.Minute); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("stale heartbeat error = %v", err)
	}
	if _, err := queue.AppendEvent(ctx, stale, EventInput{Type: "codex", Data: json.RawMessage(`{}`)}); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("stale append error = %v", err)
	}
	if _, err := queue.Complete(ctx, stale, Completion{Result: "stale"}); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("stale complete error = %v", err)
	}
	if _, err := queue.Fail(ctx, stale, Failure{Class: FailureRetryable}); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("stale fail error = %v", err)
	}
}

func openTestLocalQueue(t *testing.T, clock *time.Time, maxAttempts uint32) *LocalQueueStore {
	t.Helper()
	fileStore, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	queue, err := OpenLocalQueueStore(fileStore, LocalQueueOptions{
		DefaultMaxAttempts: maxAttempts,
		Now:                func() time.Time { return *clock },
	})
	if err != nil {
		t.Fatal(err)
	}
	return queue
}

func testQueueJob(id string, createdAt time.Time) domain.Job {
	return domain.Job{
		ID:             id,
		Status:         domain.StatusQueued,
		Prompt:         "answer with ok",
		Sandbox:        "workspace-write",
		IdempotencyKey: "idempotency-" + id,
		RequestHash:    "hash-" + id,
		CreatedAt:      createdAt,
	}
}

func mustEnqueue(t *testing.T, queue *LocalQueueStore, job domain.Job, maxAttempts uint32) {
	t.Helper()
	if _, inserted, err := queue.Enqueue(context.Background(), EnqueueRequest{Job: job, MaxAttempts: maxAttempts}, Admission{WaitingCapacity: 4}); err != nil || !inserted {
		t.Fatalf("enqueue %s = (inserted %v, %v)", job.ID, inserted, err)
	}
}

func mustClaim(t *testing.T, queue *LocalQueueStore, owner string, leaseDuration time.Duration) Claim {
	t.Helper()
	claims, err := queue.Claim(context.Background(), owner, 1, leaseDuration)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claim = (%+v, %v)", claims, err)
	}
	return claims[0]
}
