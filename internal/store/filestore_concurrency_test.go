package store

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
)

func TestFileStoreConcurrentAppendAndReplay(t *testing.T) {
	const (
		jobCount     = 16
		eventsPerJob = 64
	)
	root := t.TempDir()
	jobStore, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	jobIDs := make([]string, 0, jobCount)
	for index := 0; index < jobCount; index++ {
		id := fmt.Sprintf("%032x", index+1)
		jobIDs = append(jobIDs, id)
		_, created, createErr := jobStore.Create(domain.Job{
			ID: id, Status: domain.StatusRunning, Prompt: "stress",
			Sandbox: "read-only", CreatedAt: time.Now().UTC(),
		})
		if createErr != nil || !created {
			t.Fatalf("Create(%s) = created %v, err %v", id, created, createErr)
		}
	}

	start := make(chan struct{})
	errorsFound := make(chan error, jobCount*2)
	var workers sync.WaitGroup
	for _, id := range jobIDs {
		id := id
		workers.Add(2)
		go func() {
			defer workers.Done()
			<-start
			for sequence := uint64(1); sequence <= eventsPerJob; sequence++ {
				event := domain.Event{
					Seq: sequence, JobID: id, Type: "stress", At: time.Now().UTC(),
					Data: json.RawMessage(`{"type":"stress"}`),
				}
				if appendErr := jobStore.AppendEvent(event); appendErr != nil {
					errorsFound <- fmt.Errorf("append %s sequence %d: %w", id, sequence, appendErr)
					return
				}
			}
		}()
		go func() {
			defer workers.Done()
			<-start
			var after uint64
			for after < eventsPerJob {
				events, replayErr := jobStore.EventsAfter(id, after)
				if replayErr != nil {
					errorsFound <- fmt.Errorf("replay %s after %d: %w", id, after, replayErr)
					return
				}
				for _, event := range events {
					if event.Seq != after+1 {
						errorsFound <- fmt.Errorf("replay %s got sequence %d after %d", id, event.Seq, after)
						return
					}
					after = event.Seq
				}
				if len(events) == 0 {
					runtime.Gosched()
				}
			}
		}()
	}
	close(start)
	done := make(chan struct{})
	go func() {
		workers.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("concurrent append/replay timed out")
	}
	close(errorsFound)
	for stressErr := range errorsFound {
		t.Error(stressErr)
	}
	if t.Failed() {
		return
	}

	reopened, err := Open(root)
	if err != nil {
		t.Fatalf("Open() after stress = %v", err)
	}
	for _, id := range jobIDs {
		job, getErr := reopened.Get(id)
		if getErr != nil {
			t.Fatalf("Get(%s) = %v", id, getErr)
		}
		if job.EventCount != eventsPerJob {
			t.Errorf("Get(%s).EventCount = %d, want %d", id, job.EventCount, eventsPerJob)
		}
		events, replayErr := reopened.EventsAfter(id, 0)
		if replayErr != nil {
			t.Fatalf("EventsAfter(%s) = %v", id, replayErr)
		}
		if len(events) != eventsPerJob {
			t.Errorf("EventsAfter(%s) returned %d events, want %d", id, len(events), eventsPerJob)
		}
	}
}

func TestFileStoreConcurrentCreateJournalRecovery(t *testing.T) {
	const jobCount = 128
	root := t.TempDir()
	jobStore, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	errorsFound := make(chan error, jobCount)
	var workers sync.WaitGroup
	for index := 0; index < jobCount; index++ {
		index := index
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			id := fmt.Sprintf("%032x", index+1)
			_, created, createErr := jobStore.Create(domain.Job{
				ID: id, Status: domain.StatusQueued, Prompt: "concurrent-create",
				Sandbox: "read-only", IdempotencyKey: "create-" + id, RequestHash: "hash-" + id,
				CreatedAt: time.Now().UTC(),
			})
			if createErr != nil || !created {
				errorsFound <- fmt.Errorf("Create(%s) = created %v, err %v", id, created, createErr)
			}
		}()
	}
	close(start)
	workers.Wait()
	close(errorsFound)
	for createErr := range errorsFound {
		t.Error(createErr)
	}
	if t.Failed() {
		return
	}
	for index := 0; index < jobCount; index++ {
		id := fmt.Sprintf("%032x", index+1)
		if err := os.Remove(filepath.Join(root, "jobs", id+".json")); err != nil {
			t.Fatal(err)
		}
	}

	reopened, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < jobCount; index++ {
		id := fmt.Sprintf("%032x", index+1)
		job, getErr := reopened.Get(id)
		if getErr != nil || job.RequestHash != "hash-"+id {
			t.Fatalf("Get(%s) after journal recovery = %#v, %v", id, job, getErr)
		}
		resolved, found, findErr := reopened.FindIdempotency("create-"+id, "hash-"+id)
		if findErr != nil || !found || resolved.ID != id {
			t.Fatalf("FindIdempotency(%s) = %#v, %v, %v", id, resolved, found, findErr)
		}
	}
}

func TestFileStoreConcurrentCreateIdempotency(t *testing.T) {
	const attempts = 128
	jobStore, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	jobs := make([]domain.Job, attempts)
	created := make([]bool, attempts)
	errorsFound := make([]error, attempts)
	start := make(chan struct{})
	var workers sync.WaitGroup
	for index := 0; index < attempts; index++ {
		index := index
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			jobs[index], created[index], errorsFound[index] = jobStore.Create(domain.Job{
				ID: fmt.Sprintf("%032x", index+1), Status: domain.StatusQueued,
				Prompt: "same", Sandbox: "read-only", IdempotencyKey: "same", RequestHash: "same-hash",
				CreatedAt: time.Now().UTC(),
			})
		}()
	}
	close(start)
	workers.Wait()
	winner := ""
	createdCount := 0
	for index := range jobs {
		if errorsFound[index] != nil {
			t.Fatalf("Create(%d) = %v", index, errorsFound[index])
		}
		if created[index] {
			winner = jobs[index].ID
			createdCount++
		}
	}
	if createdCount != 1 {
		t.Fatalf("created %d jobs, want 1", createdCount)
	}
	for index := range jobs {
		if jobs[index].ID != winner {
			t.Fatalf("Create(%d).ID = %s, want %s", index, jobs[index].ID, winner)
		}
	}
}
