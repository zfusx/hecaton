package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
	"github.com/zfusx/hecaton/internal/store"
)

type instantRunner struct {
	runs atomic.Int64
}

func (r *instantRunner) Run(_ context.Context, _ domain.Job, workspace string, emit func(json.RawMessage) error) (string, error) {
	r.runs.Add(1)
	if err := emit(json.RawMessage(`{"type":"item.completed"}`)); err != nil {
		return "", err
	}
	if _, err := os.Stat(workspace); err != nil {
		return "", err
	}
	return "finished", nil
}

func (*instantRunner) Ready() error { return nil }

type blockingRunner struct {
	started chan string
}

func (r *blockingRunner) Run(ctx context.Context, job domain.Job, _ string, _ func(json.RawMessage) error) (string, error) {
	r.started <- job.ID
	<-ctx.Done()
	return "", ctx.Err()
}

func (*blockingRunner) Ready() error { return nil }

type quietRunner struct {
	duration  time.Duration
	workspace chan string
}

func (r *quietRunner) Run(ctx context.Context, _ domain.Job, workspace string, _ func(json.RawMessage) error) (string, error) {
	r.workspace <- workspace
	timer := time.NewTimer(r.duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-timer.C:
		return "quiet-finished", nil
	}
}

func (*quietRunner) Ready() error { return nil }

func TestManagerLifecycleAndIdempotency(t *testing.T) {
	jobStore, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	runner := &instantRunner{}
	manager := NewManager(jobStore, runner, Options{
		Workers: 1, QueueCapacity: 4, JobTimeout: time.Second, PromptMaxBytes: 1024,
	})
	if err := manager.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(manager.Stop)
	request := domain.SubmitRequest{Prompt: "test", IdempotencyKey: "key-1"}
	job, created, err := manager.Submit(request)
	if err != nil || !created {
		t.Fatalf("Submit() = created %v, err %v", created, err)
	}
	duplicate, created, err := manager.Submit(request)
	if err != nil || created || duplicate.ID != job.ID {
		t.Fatalf("duplicate Submit() = %#v, created %v, err %v", duplicate, created, err)
	}
	_, _, err = manager.Submit(domain.SubmitRequest{Prompt: "different", IdempotencyKey: "key-1"})
	if !errors.Is(err, store.ErrIdempotencyConflict) {
		t.Fatalf("conflicting Submit() error = %v", err)
	}
	finished := waitForStatus(t, manager, job.ID, domain.StatusSucceeded)
	if finished.Result != "finished" || finished.EventCount != 2 || runner.runs.Load() != 1 {
		t.Fatalf("finished job = %#v, runs = %d", finished, runner.runs.Load())
	}
	events, err := manager.EventsAfter(job.ID, 0)
	if err != nil || len(events) != 2 || events[1].Type != "terminal" {
		t.Fatalf("events = %#v, err = %v", events, err)
	}
}

func TestManagerBackpressureAndCancellation(t *testing.T) {
	jobStore, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	runner := &blockingRunner{started: make(chan string, 2)}
	manager := NewManager(jobStore, runner, Options{
		Workers: 1, QueueCapacity: 1, JobTimeout: 5 * time.Second, PromptMaxBytes: 1024,
	})
	if err := manager.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(manager.Stop)
	first, _, err := manager.Submit(domain.SubmitRequest{Prompt: "first"})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-runner.started:
	case <-time.After(time.Second):
		t.Fatal("first job did not start")
	}
	second, _, err := manager.Submit(domain.SubmitRequest{Prompt: "second", IdempotencyKey: "second"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := manager.Submit(domain.SubmitRequest{Prompt: "third"}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("third Submit() error = %v", err)
	}
	duplicate, created, err := manager.Submit(domain.SubmitRequest{Prompt: "second", IdempotencyKey: "second"})
	if err != nil || created || duplicate.ID != second.ID {
		t.Fatalf("full-queue idempotent submit = %#v, %v, %v", duplicate, created, err)
	}
	if _, _, err := manager.Cancel(first.ID); err != nil {
		t.Fatal(err)
	}
	waitForStatus(t, manager, first.ID, domain.StatusCanceled)
	select {
	case <-runner.started:
	case <-time.After(time.Second):
		t.Fatal("second job did not start")
	}
	if _, _, err := manager.Cancel(second.ID); err != nil {
		t.Fatal(err)
	}
	waitForStatus(t, manager, second.ID, domain.StatusCanceled)
}

func TestManagerConcurrentAdmissionAndIdempotency(t *testing.T) {
	t.Run("idempotency storm", func(t *testing.T) {
		jobStore, err := store.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		runner := &instantRunner{}
		manager := NewManager(jobStore, runner, Options{
			Workers: 4, QueueCapacity: 64, JobTimeout: time.Second, PromptMaxBytes: 1024,
		})
		if err := manager.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(manager.Stop)

		const attempts = 256
		request := domain.SubmitRequest{Prompt: "same", IdempotencyKey: "same-key"}
		jobs := make([]domain.Job, attempts)
		created := make([]bool, attempts)
		errorsFound := make([]error, attempts)
		var group sync.WaitGroup
		for index := 0; index < attempts; index++ {
			group.Add(1)
			go func(index int) {
				defer group.Done()
				jobs[index], created[index], errorsFound[index] = manager.Submit(request)
			}(index)
		}
		group.Wait()

		createdCount := 0
		for index := range jobs {
			if errorsFound[index] != nil {
				t.Fatalf("Submit(%d) = %v", index, errorsFound[index])
			}
			if jobs[index].ID != jobs[0].ID {
				t.Fatalf("Submit(%d).ID = %s, want %s", index, jobs[index].ID, jobs[0].ID)
			}
			if created[index] {
				createdCount++
			}
		}
		if createdCount != 1 {
			t.Fatalf("created %d jobs, want 1", createdCount)
		}
		waitForStatus(t, manager, jobs[0].ID, domain.StatusSucceeded)
		if runner.runs.Load() != 1 {
			t.Fatalf("runner runs = %d, want 1", runner.runs.Load())
		}
	})

	t.Run("capacity reservation", func(t *testing.T) {
		jobStore, err := store.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		const (
			workers       = 4
			queueCapacity = 32
			attempts      = 256
		)
		runner := &blockingRunner{started: make(chan string, workers)}
		manager := NewManager(jobStore, runner, Options{
			Workers: workers, QueueCapacity: queueCapacity, JobTimeout: time.Minute, PromptMaxBytes: 1024,
		})
		if err := manager.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(manager.Stop)
		for index := 0; index < workers; index++ {
			if _, _, err := manager.Submit(domain.SubmitRequest{Prompt: fmt.Sprintf("warm-%d", index)}); err != nil {
				t.Fatal(err)
			}
		}
		for index := 0; index < workers; index++ {
			select {
			case <-runner.started:
			case <-time.After(time.Second):
				t.Fatal("worker did not become active")
			}
		}

		errorsFound := make([]error, attempts)
		var group sync.WaitGroup
		for index := 0; index < attempts; index++ {
			group.Add(1)
			go func(index int) {
				defer group.Done()
				_, _, errorsFound[index] = manager.Submit(domain.SubmitRequest{
					Prompt: fmt.Sprintf("burst-%d", index), IdempotencyKey: fmt.Sprintf("burst-%d", index),
				})
			}(index)
		}
		group.Wait()

		accepted := 0
		rejected := 0
		for _, submitErr := range errorsFound {
			switch {
			case submitErr == nil:
				accepted++
			case errors.Is(submitErr, ErrQueueFull):
				rejected++
			default:
				t.Fatalf("unexpected submit error: %v", submitErr)
			}
		}
		if accepted != queueCapacity || rejected != attempts-queueCapacity {
			t.Fatalf("accepted=%d rejected=%d, want %d and %d", accepted, rejected, queueCapacity, attempts-queueCapacity)
		}
	})
}

func TestManagerRecoversRunningJob(t *testing.T) {
	root := t.TempDir()
	jobStore, err := store.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now().UTC()
	job := domain.Job{
		ID: "0123456789abcdef0123456789abcdef", Status: domain.StatusRunning,
		Prompt: "recover", Sandbox: "read-only", CreatedAt: started.Add(-time.Minute), StartedAt: &started,
	}
	if _, _, err := jobStore.Create(job); err != nil {
		t.Fatal(err)
	}
	reopened, err := store.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	runner := &instantRunner{}
	manager := NewManager(reopened, runner, Options{
		Workers: 1, QueueCapacity: 2, JobTimeout: time.Second, PromptMaxBytes: 1024,
	})
	if err := manager.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(manager.Stop)
	waitForStatus(t, manager, job.ID, domain.StatusSucceeded)
}

func TestManagerRenewsQuietLeaseAndScopesAttemptWorkspace(t *testing.T) {
	jobStore, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	runner := &quietRunner{duration: 750 * time.Millisecond, workspace: make(chan string, 1)}
	manager := NewManager(jobStore, runner, Options{
		Workers:         1,
		QueueCapacity:   2,
		JobTimeout:      2 * time.Second,
		PromptMaxBytes:  1024,
		LeaseDuration:   500 * time.Millisecond,
		HeartbeatPeriod: 100 * time.Millisecond,
	})
	if err := manager.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(manager.Stop)
	job, created, err := manager.Submit(domain.SubmitRequest{Prompt: "quiet lease"})
	if err != nil || !created {
		t.Fatalf("Submit() = created %v, err %v", created, err)
	}
	select {
	case workspace := <-runner.workspace:
		wantSuffix := filepath.Join(job.ID, "attempt-1-generation-1", "worktree")
		if !strings.HasSuffix(workspace, wantSuffix) {
			t.Fatalf("workspace = %q, want suffix %q", workspace, wantSuffix)
		}
	case <-time.After(time.Second):
		t.Fatal("quiet runner did not start")
	}
	finished := waitForStatus(t, manager, job.ID, domain.StatusSucceeded)
	if finished.Result != "quiet-finished" || finished.EventCount != 1 {
		t.Fatalf("finished job = %#v", finished)
	}
}

func TestPrepareWorkspaceRejectsSymlink(t *testing.T) {
	template := t.TempDir()
	if err := os.Symlink(filepath.Join(template, "missing"), filepath.Join(template, "link")); err != nil {
		t.Fatal(err)
	}
	if err := prepareWorkspace(filepath.Join(t.TempDir(), "worktree"), template); err == nil {
		t.Fatal("prepareWorkspace() accepted a symlink")
	}
}

func waitForStatus(t *testing.T, manager *Manager, id string, wanted domain.Status) domain.Job {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		job, err := manager.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		if job.Status == wanted {
			return job
		}
		time.Sleep(10 * time.Millisecond)
	}
	job, _ := manager.Get(id)
	t.Fatalf("job status = %s, want %s", job.Status, wanted)
	return domain.Job{}
}
