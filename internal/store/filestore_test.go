package store

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
)

func TestFileStorePersistsJobsIdempotencyAndEvents(t *testing.T) {
	root := t.TempDir()
	jobStore, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	job := domain.Job{
		ID: "0123456789abcdef0123456789abcdef", Status: domain.StatusQueued,
		Prompt: "test", Sandbox: "read-only", IdempotencyKey: "same", RequestHash: "hash",
		CreatedAt: time.Now().UTC(),
	}
	created, isNew, err := jobStore.Create(job)
	if err != nil || !isNew || created.ID != job.ID {
		t.Fatalf("Create() = %#v, %v, %v", created, isNew, err)
	}
	duplicate, isNew, err := jobStore.Create(job)
	if err != nil || isNew || duplicate.ID != job.ID {
		t.Fatalf("duplicate Create() = %#v, %v, %v", duplicate, isNew, err)
	}
	conflict := job
	conflict.ID = "abcdef0123456789abcdef0123456789"
	conflict.RequestHash = "different"
	if _, _, err := jobStore.Create(conflict); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("conflict error = %v", err)
	}
	event := domain.Event{
		Seq: 1, JobID: job.ID, Type: "codex", At: time.Now().UTC(), Data: json.RawMessage(`{"ok":true}`),
	}
	if err := jobStore.AppendEvent(event); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := reopened.Get(job.ID)
	if err != nil || loaded.RequestHash != "hash" || loaded.EventCount != 1 {
		t.Fatalf("reopened Get() = %#v, %v", loaded, err)
	}
	events, err := reopened.EventsAfter(job.ID, 0)
	if err != nil || len(events) != 1 || events[0].Seq != 1 {
		t.Fatalf("EventsAfter() = %#v, %v", events, err)
	}
	resolved, found, err := reopened.FindIdempotency("same", "hash")
	if err != nil || !found || resolved.ID != job.ID {
		t.Fatalf("FindIdempotency() = %#v, %v, %v", resolved, found, err)
	}
}

func TestWorkspaceRejectsInvalidID(t *testing.T) {
	jobStore, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := jobStore.Workspace("../escape"); err == nil {
		t.Fatal("Workspace() accepted invalid id")
	}
}

func TestFileStoreRecoversCreatedJobFromJournal(t *testing.T) {
	root := t.TempDir()
	jobStore, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	job := domain.Job{
		ID: "11111111111111111111111111111111", Status: domain.StatusQueued,
		Prompt: "journal", Sandbox: "read-only", IdempotencyKey: "journal-key", RequestHash: "journal-hash",
		CreatedAt: time.Now().UTC(),
	}
	if _, created, err := jobStore.Create(job); err != nil || !created {
		t.Fatalf("Create() = created %v, err %v", created, err)
	}
	if err := os.Remove(filepath.Join(root, "jobs", job.ID+".json")); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := reopened.Get(job.ID)
	if err != nil || loaded.Status != domain.StatusQueued || loaded.RequestHash != job.RequestHash {
		t.Fatalf("Get() after journal recovery = %#v, %v", loaded, err)
	}
	resolved, found, err := reopened.FindIdempotency(job.IdempotencyKey, job.RequestHash)
	if err != nil || !found || resolved.ID != job.ID {
		t.Fatalf("FindIdempotency() after journal recovery = %#v, %v, %v", resolved, found, err)
	}
}

func TestFileStoreRejectsCorruptCreateJournal(t *testing.T) {
	root := t.TempDir()
	jobStore, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	job := domain.Job{
		ID: "22222222222222222222222222222222", Status: domain.StatusQueued,
		Prompt: "journal", Sandbox: "read-only", CreatedAt: time.Now().UTC(),
	}
	if _, created, err := jobStore.Create(job); err != nil || !created {
		t.Fatalf("Create() = created %v, err %v", created, err)
	}
	journalPath := filepath.Join(root, "job-creates.wal")
	file, err := os.OpenFile(journalPath, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte{0xff}); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(root); err == nil {
		t.Fatal("Open() accepted a truncated create journal")
	}
}
