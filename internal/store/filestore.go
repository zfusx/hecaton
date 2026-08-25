package store

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/zfusx/hecaton/internal/domain"
)

var (
	ErrNotFound            = errors.New("job not found")
	ErrIdempotencyConflict = errors.New("idempotency key already used for another request")
)

type persistedJob struct {
	domain.Job
	RequestHash string `json:"request_hash"`
}

type createReservation struct {
	done chan struct{}
}

type FileStore struct {
	mu            sync.RWMutex
	projectionMu  sync.RWMutex
	root          string
	jobsDir       string
	eventsDir     string
	workDir       string
	journal       *createJournal
	projectionErr error
	jobs          map[string]domain.Job
	idempotency   map[string]string
	jobLocks      map[string]*sync.Mutex
	pendingIDs    map[string]*createReservation
	pendingKeys   map[string]*createReservation
}

func Open(root string) (*FileStore, error) {
	s := &FileStore{
		root:        root,
		jobsDir:     filepath.Join(root, "jobs"),
		eventsDir:   filepath.Join(root, "events"),
		workDir:     filepath.Join(root, "workspaces"),
		jobs:        make(map[string]domain.Job),
		idempotency: make(map[string]string),
		jobLocks:    make(map[string]*sync.Mutex),
		pendingIDs:  make(map[string]*createReservation),
		pendingKeys: make(map[string]*createReservation),
	}
	for _, dir := range []string{s.root, s.jobsDir, s.eventsDir, s.workDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("create data directory: %w", err)
		}
	}
	entries, err := os.ReadDir(s.jobsDir)
	if err != nil {
		return nil, fmt.Errorf("read jobs: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		data, readErr := os.ReadFile(filepath.Join(s.jobsDir, entry.Name()))
		if readErr != nil {
			return nil, fmt.Errorf("read job %s: %w", entry.Name(), readErr)
		}
		var stored persistedJob
		if unmarshalErr := json.Unmarshal(data, &stored); unmarshalErr != nil {
			return nil, fmt.Errorf("decode job %s: %w", entry.Name(), unmarshalErr)
		}
		stored.Job.RequestHash = stored.RequestHash
		s.jobs[stored.ID] = stored.Job
		s.jobLocks[stored.ID] = &sync.Mutex{}
		if stored.IdempotencyKey != "" {
			if previous, exists := s.idempotency[stored.IdempotencyKey]; exists && previous != stored.ID {
				return nil, fmt.Errorf("duplicate persisted idempotency key %q", stored.IdempotencyKey)
			}
			s.idempotency[stored.IdempotencyKey] = stored.ID
		}
	}
	journalPath := filepath.Join(s.root, "job-creates.wal")
	journalJobs, err := readCreateJournal(journalPath)
	if err != nil {
		return nil, err
	}
	for _, journalJob := range journalJobs {
		if existing, exists := s.jobs[journalJob.ID]; exists {
			if existing.RequestHash != journalJob.RequestHash || existing.IdempotencyKey != journalJob.IdempotencyKey {
				return nil, fmt.Errorf("create journal conflicts with persisted job %s", journalJob.ID)
			}
			continue
		}
		if journalJob.IdempotencyKey != "" {
			if previous, exists := s.idempotency[journalJob.IdempotencyKey]; exists && previous != journalJob.ID {
				return nil, fmt.Errorf("create journal has duplicate idempotency key %q", journalJob.IdempotencyKey)
			}
			s.idempotency[journalJob.IdempotencyKey] = journalJob.ID
		}
		s.jobs[journalJob.ID] = journalJob.Clone()
		s.jobLocks[journalJob.ID] = &sync.Mutex{}
	}
	s.journal = newCreateJournal(journalPath)
	for id, job := range s.jobs {
		lastSeq, seqErr := lastEventSeq(filepath.Join(s.eventsDir, id+".jsonl"))
		if seqErr != nil {
			return nil, fmt.Errorf("recover event sequence for job %s: %w", id, seqErr)
		}
		if lastSeq < job.EventCount {
			return nil, fmt.Errorf("event log for job %s ends at %d before persisted sequence %d", id, lastSeq, job.EventCount)
		}
		job.EventCount = lastSeq
		s.jobs[id] = job
	}
	return s, nil
}

func (s *FileStore) Create(job domain.Job) (domain.Job, bool, error) {
	for {
		s.mu.Lock()
		if job.IdempotencyKey != "" {
			if id, ok := s.idempotency[job.IdempotencyKey]; ok {
				existing := s.jobs[id]
				s.mu.Unlock()
				if existing.RequestHash != job.RequestHash {
					return domain.Job{}, false, ErrIdempotencyConflict
				}
				return existing.Clone(), false, nil
			}
			if pending := s.pendingKeys[job.IdempotencyKey]; pending != nil {
				done := pending.done
				s.mu.Unlock()
				<-done
				continue
			}
		}
		if _, exists := s.jobs[job.ID]; exists {
			s.mu.Unlock()
			return domain.Job{}, false, errors.New("job id collision")
		}
		if pending := s.pendingIDs[job.ID]; pending != nil {
			done := pending.done
			s.mu.Unlock()
			<-done
			continue
		}
		reservation := &createReservation{done: make(chan struct{})}
		s.pendingIDs[job.ID] = reservation
		if job.IdempotencyKey != "" {
			s.pendingKeys[job.IdempotencyKey] = reservation
		}
		s.mu.Unlock()

		err := s.journal.Commit(job)
		if err == nil {
			if projectionErr := s.persistSnapshot(job, false); projectionErr != nil {
				s.recordProjectionError(projectionErr)
			}
		}
		s.mu.Lock()
		delete(s.pendingIDs, job.ID)
		if job.IdempotencyKey != "" {
			delete(s.pendingKeys, job.IdempotencyKey)
		}
		if err == nil {
			s.jobs[job.ID] = job.Clone()
			s.jobLocks[job.ID] = &sync.Mutex{}
			if job.IdempotencyKey != "" {
				s.idempotency[job.IdempotencyKey] = job.ID
			}
		}
		close(reservation.done)
		s.mu.Unlock()
		if err != nil {
			return domain.Job{}, false, err
		}
		return job.Clone(), true, nil
	}
}

func (s *FileStore) Get(id string) (domain.Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	job, ok := s.jobs[id]
	if !ok {
		return domain.Job{}, ErrNotFound
	}
	return job.Clone(), nil
}

func (s *FileStore) FindIdempotency(key, requestHash string) (domain.Job, bool, error) {
	if key == "" {
		return domain.Job{}, false, nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	id, ok := s.idempotency[key]
	if !ok {
		return domain.Job{}, false, nil
	}
	job := s.jobs[id]
	if job.RequestHash != requestHash {
		return domain.Job{}, true, ErrIdempotencyConflict
	}
	return job.Clone(), true, nil
}

func (s *FileStore) Update(id string, mutate func(*domain.Job) error) (domain.Job, error) {
	jobLock, ok := s.jobLock(id)
	if !ok {
		return domain.Job{}, ErrNotFound
	}
	jobLock.Lock()
	defer jobLock.Unlock()
	s.mu.RLock()
	job, ok := s.jobs[id]
	s.mu.RUnlock()
	if !ok {
		return domain.Job{}, ErrNotFound
	}
	if err := mutate(&job); err != nil {
		return domain.Job{}, err
	}
	if err := s.persistSnapshot(job, true); err != nil {
		return domain.Job{}, err
	}
	s.mu.Lock()
	s.jobs[id] = job.Clone()
	s.mu.Unlock()
	return job.Clone(), nil
}

func (s *FileStore) Nonterminal() []domain.Job {
	s.mu.RLock()
	defer s.mu.RUnlock()
	jobs := make([]domain.Job, 0)
	for _, job := range s.jobs {
		if !job.Status.Terminal() {
			jobs = append(jobs, job.Clone())
		}
	}
	sort.Slice(jobs, func(i, j int) bool {
		return jobs[i].CreatedAt.Before(jobs[j].CreatedAt)
	})
	return jobs
}

func (s *FileStore) AppendEvent(event domain.Event) error {
	jobLock, ok := s.jobLock(event.JobID)
	if !ok {
		return ErrNotFound
	}
	jobLock.Lock()
	defer jobLock.Unlock()
	s.mu.RLock()
	job, ok := s.jobs[event.JobID]
	s.mu.RUnlock()
	if !ok {
		return ErrNotFound
	}
	if event.Seq != job.EventCount+1 {
		return fmt.Errorf("event sequence %d does not follow %d", event.Seq, job.EventCount)
	}
	line, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode event: %w", err)
	}
	path := filepath.Join(s.eventsDir, event.JobID+".jsonl")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("open event log: %w", err)
	}
	if _, err = file.Write(append(line, '\n')); err != nil {
		_ = file.Close()
		return fmt.Errorf("append event: %w", err)
	}
	if err = file.Close(); err != nil {
		return fmt.Errorf("close event log: %w", err)
	}
	job.EventCount = event.Seq
	s.mu.Lock()
	s.jobs[event.JobID] = job
	s.mu.Unlock()
	return nil
}

func (s *FileStore) EventsAfter(id string, after uint64) ([]domain.Event, error) {
	jobLock, ok := s.jobLock(id)
	if !ok {
		return nil, ErrNotFound
	}
	jobLock.Lock()
	defer jobLock.Unlock()
	s.mu.RLock()
	_, ok = s.jobs[id]
	s.mu.RUnlock()
	if !ok {
		return nil, ErrNotFound
	}
	file, err := os.Open(filepath.Join(s.eventsDir, id+".jsonl"))
	if errors.Is(err, os.ErrNotExist) {
		return []domain.Event{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("open event log: %w", err)
	}
	defer file.Close()
	decoder := json.NewDecoder(bufio.NewReader(file))
	events := make([]domain.Event, 0)
	for {
		var event domain.Event
		if err := decoder.Decode(&event); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return nil, fmt.Errorf("decode event log: %w", err)
		}
		if event.Seq > after {
			events = append(events, event)
		}
	}
	return events, nil
}

func (s *FileStore) Workspace(id string) (string, error) {
	if !validID(id) {
		return "", errors.New("invalid job id")
	}
	return filepath.Join(s.workDir, id, "worktree"), nil
}

func (s *FileStore) Probe() error {
	s.projectionMu.RLock()
	projectionErr := s.projectionErr
	s.projectionMu.RUnlock()
	if projectionErr != nil {
		return fmt.Errorf("job snapshot projection: %w", projectionErr)
	}
	if err := s.journal.Err(); err != nil {
		return err
	}
	file, err := os.CreateTemp(s.root, ".probe-")
	if err != nil {
		return err
	}
	name := file.Name()
	if err := file.Close(); err != nil {
		return err
	}
	return os.Remove(name)
}

func (s *FileStore) jobLock(id string) (*sync.Mutex, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	lock, ok := s.jobLocks[id]
	return lock, ok
}

func (s *FileStore) recordProjectionError(err error) {
	s.projectionMu.Lock()
	if s.projectionErr == nil {
		s.projectionErr = err
	}
	s.projectionMu.Unlock()
}

func (s *FileStore) persistSnapshot(job domain.Job, durable bool) error {
	stored := persistedJob{Job: job, RequestHash: job.RequestHash}
	data, err := json.MarshalIndent(stored, "", "  ")
	if err != nil {
		return fmt.Errorf("encode job: %w", err)
	}
	path := filepath.Join(s.jobsDir, job.ID+".json")
	tmp, err := os.CreateTemp(s.jobsDir, ".job-")
	if err != nil {
		return fmt.Errorf("create job temp file: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if err := tmp.Chmod(0o600); err != nil {
		cleanup()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return fmt.Errorf("write job: %w", err)
	}
	if durable {
		if err := tmp.Sync(); err != nil {
			cleanup()
			return fmt.Errorf("sync job: %w", err)
		}
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return fmt.Errorf("close job: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		cleanup()
		return fmt.Errorf("replace job: %w", err)
	}
	return nil
}

func validID(id string) bool {
	if len(id) != 32 {
		return false
	}
	return strings.IndexFunc(id, func(r rune) bool {
		return r < '0' || r > '9' && r < 'a' || r > 'f'
	}) == -1
}

func lastEventSeq(path string) (uint64, error) {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer file.Close()
	decoder := json.NewDecoder(bufio.NewReader(file))
	var last uint64
	for {
		var event domain.Event
		if err := decoder.Decode(&event); errors.Is(err, io.EOF) {
			return last, nil
		} else if err != nil {
			return 0, err
		}
		if event.Seq != last+1 {
			return 0, fmt.Errorf("sequence %d does not follow %d", event.Seq, last)
		}
		last = event.Seq
	}
}
