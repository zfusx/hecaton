package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
)

var (
	ErrQueueFull          = errors.New("job queue is full")
	ErrLeaseLost          = errors.New("job lease lost")
	ErrCancelRequested    = errors.New("job cancellation requested")
	ErrTerminal           = errors.New("job is terminal")
	ErrSchemaIncompatible = errors.New("queue schema incompatible")
	ErrBackendUnavailable = errors.New("queue backend unavailable")
)

type QueueState string

const (
	QueueAvailable QueueState = "available"
	QueueLeased    QueueState = "leased"
	QueueRetryWait QueueState = "retry_wait"
	QueueDone      QueueState = "done"
	QueueDead      QueueState = "dead"
)

type FailureClass string

const (
	FailureRetryable FailureClass = "retryable"
	FailurePermanent FailureClass = "permanent"
	FailureCanceled  FailureClass = "canceled"
)

type EnqueueRequest struct {
	Job         domain.Job
	MaxAttempts uint32
}

type Admission struct {
	WaitingCapacity int
}

type LeaseToken struct {
	JobID      string
	Owner      string
	Generation uint64
	ExpiresAt  time.Time
}

type Claim struct {
	Job     domain.Job
	Token   LeaseToken
	Attempt uint32
}

type EventInput struct {
	Type string
	Data json.RawMessage
}

type Completion struct {
	Result string
}

type Failure struct {
	Class   FailureClass
	Code    string
	Message string
	RetryAt time.Time
}

type FailOutcome string

const (
	FailRetried  FailOutcome = "retried"
	FailDead     FailOutcome = "dead"
	FailCanceled FailOutcome = "canceled"
)

type FailResult struct {
	Job     domain.Job
	Outcome FailOutcome
}

type CancelResult struct {
	Job             domain.Job
	AlreadyTerminal bool
	Requested       bool
}

type RecoverySummary struct {
	Retried  int
	Canceled int
	Dead     int
}

type QueueStats struct {
	Waiting            int
	Leased             int
	RetryWaiting       int
	Dead               int
	OldestAvailableAge time.Duration
}

// QueueStore is the lease-aware correctness boundary used by API and worker
// processes. Implementations must fence every worker mutation with LeaseToken.
type QueueStore interface {
	Enqueue(context.Context, EnqueueRequest, Admission) (domain.Job, bool, error)
	Get(context.Context, string) (domain.Job, error)
	EventsAfter(context.Context, string, uint64) ([]domain.Event, error)
	Claim(context.Context, string, int, time.Duration) ([]Claim, error)
	Heartbeat(context.Context, LeaseToken, time.Duration) (LeaseToken, error)
	AppendEvent(context.Context, LeaseToken, EventInput) (domain.Event, error)
	Complete(context.Context, LeaseToken, Completion) (domain.Job, error)
	Fail(context.Context, LeaseToken, Failure) (FailResult, error)
	Cancel(context.Context, string) (CancelResult, error)
	RecoverExpired(context.Context, int) (RecoverySummary, error)
	Stats(context.Context) (QueueStats, error)
	Probe(context.Context) error
}

type LocalQueueOptions struct {
	DefaultMaxAttempts uint32
	Now                func() time.Time
}

type localQueueEntry struct {
	state           QueueState
	busy            bool
	createdAt       time.Time
	availableAt     time.Time
	attempt         uint32
	maxAttempts     uint32
	generation      uint64
	owner           string
	expiresAt       time.Time
	cancelRequested bool
	lastToken       LeaseToken
}

// LocalQueueStore adapts FileStore-era persistence to QueueStore for one
// process. Its mutex is the atomicity boundary for admission and lease state;
// lease metadata intentionally resets on process restart. PostgreSQL is the
// multi-process authority planned by QUEUE_CONTRACT.md.
type LocalQueueStore struct {
	store Store
	now   func() time.Time

	mu               sync.Mutex
	entries          map[string]*localQueueEntry
	reserved         int
	jobLocks         [256]sync.Mutex
	idempotencyLocks [256]sync.Mutex
}

func OpenLocalQueueStore(jobStore Store, opts LocalQueueOptions) (*LocalQueueStore, error) {
	if jobStore == nil {
		return nil, errors.New("local queue requires a store")
	}
	if opts.DefaultMaxAttempts == 0 {
		opts.DefaultMaxAttempts = 3
	}
	if opts.Now == nil {
		opts.Now = func() time.Time { return time.Now().UTC() }
	}
	queue := &LocalQueueStore{
		store:   jobStore,
		now:     opts.Now,
		entries: make(map[string]*localQueueEntry),
	}
	now := queue.backendNow()
	for _, pending := range jobStore.Nonterminal() {
		if pending.Status == domain.StatusRunning {
			updated, err := jobStore.Update(pending.ID, func(job *domain.Job) error {
				job.Status = domain.StatusQueued
				job.StartedAt = nil
				job.FinishedAt = nil
				job.Error = ""
				return nil
			})
			if err != nil {
				return nil, fmt.Errorf("recover job %s: %w", pending.ID, err)
			}
			pending = updated
		}
		queue.entries[pending.ID] = &localQueueEntry{
			state:       QueueAvailable,
			createdAt:   pending.CreatedAt,
			availableAt: now,
			maxAttempts: opts.DefaultMaxAttempts,
		}
	}
	return queue, nil
}

func (q *LocalQueueStore) Enqueue(ctx context.Context, request EnqueueRequest, admission Admission) (domain.Job, bool, error) {
	if err := contextError(ctx); err != nil {
		return domain.Job{}, false, err
	}
	if request.Job.ID == "" || request.Job.Status != domain.StatusQueued {
		return domain.Job{}, false, errors.New("enqueue requires a queued job with an id")
	}
	if request.MaxAttempts == 0 {
		return domain.Job{}, false, errors.New("enqueue requires positive max attempts")
	}
	if admission.WaitingCapacity <= 0 {
		return domain.Job{}, false, errors.New("enqueue requires positive waiting capacity")
	}

	if request.Job.IdempotencyKey != "" {
		lock := &q.idempotencyLocks[localStripe(request.Job.IdempotencyKey)]
		lock.Lock()
		defer lock.Unlock()
	}
	if existing, found, err := q.store.FindIdempotency(request.Job.IdempotencyKey, request.Job.RequestHash); found || err != nil {
		return existing, false, err
	}
	q.mu.Lock()
	if q.waitingLocked() >= admission.WaitingCapacity {
		q.mu.Unlock()
		return domain.Job{}, false, ErrQueueFull
	}
	q.reserved++
	q.mu.Unlock()
	created, inserted, err := q.store.Create(request.Job)
	q.mu.Lock()
	q.reserved--
	if err != nil || !inserted {
		q.mu.Unlock()
		return created, inserted, err
	}
	now := q.backendNow()
	q.entries[created.ID] = &localQueueEntry{
		state:       QueueAvailable,
		createdAt:   created.CreatedAt,
		availableAt: now,
		maxAttempts: request.MaxAttempts,
	}
	q.mu.Unlock()
	return created, true, nil
}

func (q *LocalQueueStore) Get(ctx context.Context, id string) (domain.Job, error) {
	if err := contextError(ctx); err != nil {
		return domain.Job{}, err
	}
	lock := q.jobLock(id)
	lock.Lock()
	defer lock.Unlock()
	return q.store.Get(id)
}

func (q *LocalQueueStore) EventsAfter(ctx context.Context, id string, after uint64) ([]domain.Event, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	lock := q.jobLock(id)
	lock.Lock()
	defer lock.Unlock()
	return q.store.EventsAfter(id, after)
}

func (q *LocalQueueStore) Claim(ctx context.Context, owner string, freeSlots int, leaseDuration time.Duration) ([]Claim, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	if owner == "" || freeSlots <= 0 || leaseDuration <= 0 {
		return nil, errors.New("claim requires owner, free slots, and positive lease duration")
	}

	q.mu.Lock()
	now := q.backendNow()
	candidates := make([]string, 0)
	for id, entry := range q.entries {
		if !entry.busy && (entry.state == QueueAvailable || entry.state == QueueRetryWait) && !entry.availableAt.After(now) {
			candidates = append(candidates, id)
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		left, right := q.entries[candidates[i]], q.entries[candidates[j]]
		if !left.availableAt.Equal(right.availableAt) {
			return left.availableAt.Before(right.availableAt)
		}
		if !left.createdAt.Equal(right.createdAt) {
			return left.createdAt.Before(right.createdAt)
		}
		return candidates[i] < candidates[j]
	})
	if len(candidates) == 0 {
		q.mu.Unlock()
		return []Claim{}, nil
	}

	// The local adapter claims one job per call. This is within the at-most
	// freeSlots contract and avoids a partial batch if FileStore persistence
	// fails. Shared transactional backends may claim a larger batch atomically.
	id := candidates[0]
	entry := q.entries[id]
	entry.busy = true
	q.mu.Unlock()

	lock := q.jobLock(id)
	lock.Lock()
	defer lock.Unlock()
	if err := contextError(ctx); err != nil {
		q.mu.Lock()
		entry.busy = false
		q.mu.Unlock()
		return nil, err
	}
	q.mu.Lock()
	if entry.state != QueueAvailable && entry.state != QueueRetryWait || entry.availableAt.After(now) {
		entry.busy = false
		q.mu.Unlock()
		return []Claim{}, nil
	}
	if entry.generation == ^uint64(0) {
		entry.busy = false
		q.mu.Unlock()
		return nil, errors.New("lease generation exhausted")
	}
	previous := *entry
	entry.state = QueueLeased
	entry.attempt++
	entry.generation++
	entry.owner = owner
	entry.expiresAt = now.Add(leaseDuration)
	entry.cancelRequested = false
	token := q.tokenLocked(id, entry)
	q.mu.Unlock()
	startedAt := now
	job, err := q.store.Update(id, func(current *domain.Job) error {
		if current.Status != domain.StatusQueued {
			return fmt.Errorf("claim job %s: expected queued status, got %s", id, current.Status)
		}
		current.Status = domain.StatusRunning
		current.StartedAt = &startedAt
		current.FinishedAt = nil
		current.Error = ""
		return nil
	})
	if err != nil {
		q.mu.Lock()
		*entry = previous
		q.mu.Unlock()
		return nil, err
	}
	q.mu.Lock()
	entry.busy = false
	q.mu.Unlock()
	return []Claim{{Job: job, Token: token, Attempt: entry.attempt}}, nil
}

func (q *LocalQueueStore) Heartbeat(ctx context.Context, token LeaseToken, leaseDuration time.Duration) (LeaseToken, error) {
	if err := contextError(ctx); err != nil {
		return LeaseToken{}, err
	}
	if leaseDuration <= 0 {
		return LeaseToken{}, errors.New("heartbeat requires positive lease duration")
	}
	lock := q.jobLock(token.JobID)
	lock.Lock()
	defer lock.Unlock()
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.backendNow()
	entry, err := q.validateLeaseLocked(token, now, true)
	if err != nil {
		return LeaseToken{}, err
	}
	entry.expiresAt = now.Add(leaseDuration)
	return q.tokenLocked(token.JobID, entry), nil
}

func (q *LocalQueueStore) AppendEvent(ctx context.Context, token LeaseToken, input EventInput) (domain.Event, error) {
	if err := contextError(ctx); err != nil {
		return domain.Event{}, err
	}
	if input.Type == "" {
		return domain.Event{}, errors.New("event type is required")
	}
	lock := q.jobLock(token.JobID)
	lock.Lock()
	defer lock.Unlock()
	now := q.backendNow()
	q.mu.Lock()
	_, err := q.validateLeaseLocked(token, now, true)
	q.mu.Unlock()
	if err != nil {
		return domain.Event{}, err
	}
	job, err := q.store.Get(token.JobID)
	if err != nil {
		return domain.Event{}, err
	}
	event := domain.Event{
		Seq:   job.EventCount + 1,
		JobID: token.JobID,
		Type:  input.Type,
		At:    now,
		Data:  append(json.RawMessage(nil), input.Data...),
	}
	if err := q.store.AppendEvent(event); err != nil {
		return domain.Event{}, err
	}
	return event, nil
}

func (q *LocalQueueStore) Complete(ctx context.Context, token LeaseToken, completion Completion) (domain.Job, error) {
	if err := contextError(ctx); err != nil {
		return domain.Job{}, err
	}
	lock := q.jobLock(token.JobID)
	lock.Lock()
	defer lock.Unlock()
	q.mu.Lock()
	entry := q.entries[token.JobID]
	if entry != nil && (entry.state == QueueDone || entry.state == QueueDead) && equalToken(entry.lastToken, token) {
		q.mu.Unlock()
		return q.store.Get(token.JobID)
	}
	now := q.backendNow()
	entry, err := q.validateLeaseLocked(token, now, true)
	if err != nil {
		q.mu.Unlock()
		return domain.Job{}, err
	}
	q.mu.Unlock()
	job, err := q.terminalLocked(token.JobID, domain.StatusSucceeded, completion.Result, "", now)
	if err != nil {
		return domain.Job{}, err
	}
	q.mu.Lock()
	q.finishEntryLocked(entry, QueueDone, token)
	q.mu.Unlock()
	return job, nil
}

func (q *LocalQueueStore) Fail(ctx context.Context, token LeaseToken, failure Failure) (FailResult, error) {
	if err := contextError(ctx); err != nil {
		return FailResult{}, err
	}
	if failure.Class != FailureRetryable && failure.Class != FailurePermanent && failure.Class != FailureCanceled {
		return FailResult{}, errors.New("invalid failure class")
	}
	lock := q.jobLock(token.JobID)
	lock.Lock()
	defer lock.Unlock()
	q.mu.Lock()
	entry := q.entries[token.JobID]
	if entry != nil && (entry.state == QueueDone || entry.state == QueueDead) && equalToken(entry.lastToken, token) {
		q.mu.Unlock()
		job, err := q.store.Get(token.JobID)
		return FailResult{Job: job, Outcome: terminalOutcome(job.Status)}, err
	}
	now := q.backendNow()
	entry, err := q.validateLeaseLocked(token, now, failure.Class != FailureCanceled)
	if err != nil {
		q.mu.Unlock()
		return FailResult{}, err
	}
	q.mu.Unlock()
	if failure.Class == FailureRetryable && entry.attempt < entry.maxAttempts {
		retryAt := failure.RetryAt
		if retryAt.IsZero() || retryAt.Before(now) {
			retryAt = now
		}
		job, updateErr := q.store.Update(token.JobID, func(current *domain.Job) error {
			if current.Status.Terminal() {
				return ErrTerminal
			}
			current.Status = domain.StatusQueued
			current.StartedAt = nil
			current.FinishedAt = nil
			current.Error = boundedQueueText(failure.Message)
			return nil
		})
		if updateErr != nil {
			return FailResult{}, updateErr
		}
		q.mu.Lock()
		entry.state = QueueRetryWait
		entry.availableAt = retryAt
		entry.owner = ""
		entry.expiresAt = time.Time{}
		entry.cancelRequested = false
		q.mu.Unlock()
		return FailResult{Job: job, Outcome: FailRetried}, nil
	}
	status, outcome := domain.StatusFailed, FailDead
	message := failure.Message
	if failure.Class == FailureCanceled {
		status, outcome = domain.StatusCanceled, FailCanceled
		if message == "" {
			message = "canceled"
		}
	}
	job, err := q.terminalLocked(token.JobID, status, "", boundedQueueText(message), now)
	if err != nil {
		return FailResult{}, err
	}
	state := QueueDead
	if status == domain.StatusCanceled {
		state = QueueDone
	}
	q.mu.Lock()
	q.finishEntryLocked(entry, state, token)
	q.mu.Unlock()
	return FailResult{Job: job, Outcome: outcome}, nil
}

func (q *LocalQueueStore) Cancel(ctx context.Context, id string) (CancelResult, error) {
	if err := contextError(ctx); err != nil {
		return CancelResult{}, err
	}
	lock := q.jobLock(id)
	lock.Lock()
	defer lock.Unlock()
	job, err := q.store.Get(id)
	if err != nil {
		return CancelResult{}, err
	}
	if job.Status.Terminal() {
		return CancelResult{Job: job, AlreadyTerminal: true}, nil
	}
	q.mu.Lock()
	entry := q.entries[id]
	if entry == nil {
		q.mu.Unlock()
		return CancelResult{}, errors.New("nonterminal job has no queue record")
	}
	if entry.state == QueueLeased {
		entry.cancelRequested = true
		q.mu.Unlock()
		return CancelResult{Job: job, Requested: true}, nil
	}
	if entry.state != QueueAvailable && entry.state != QueueRetryWait {
		q.mu.Unlock()
		return CancelResult{}, ErrTerminal
	}
	q.mu.Unlock()
	now := q.backendNow()
	job, err = q.terminalLocked(id, domain.StatusCanceled, "", "canceled before execution", now)
	if err != nil {
		return CancelResult{}, err
	}
	q.mu.Lock()
	q.finishEntryLocked(entry, QueueDone, LeaseToken{})
	q.mu.Unlock()
	return CancelResult{Job: job}, nil
}

func (q *LocalQueueStore) RecoverExpired(ctx context.Context, limit int) (RecoverySummary, error) {
	if err := contextError(ctx); err != nil {
		return RecoverySummary{}, err
	}
	if limit <= 0 {
		return RecoverySummary{}, errors.New("recovery limit must be positive")
	}
	q.mu.Lock()
	now := q.backendNow()
	ids := make([]string, 0)
	for id, entry := range q.entries {
		if !entry.busy && entry.state == QueueLeased && !entry.expiresAt.After(now) {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool {
		left, right := q.entries[ids[i]], q.entries[ids[j]]
		if !left.expiresAt.Equal(right.expiresAt) {
			return left.expiresAt.Before(right.expiresAt)
		}
		return ids[i] < ids[j]
	})
	if len(ids) > limit {
		ids = ids[:limit]
	}
	for _, id := range ids {
		q.entries[id].busy = true
	}
	q.mu.Unlock()
	defer q.clearBusy(ids)
	var summary RecoverySummary
	for _, id := range ids {
		lock := q.jobLock(id)
		lock.Lock()
		if err := contextError(ctx); err != nil {
			q.mu.Lock()
			q.entries[id].busy = false
			q.mu.Unlock()
			lock.Unlock()
			return summary, err
		}
		q.mu.Lock()
		entry := q.entries[id]
		if entry.state != QueueLeased || entry.expiresAt.After(now) {
			entry.busy = false
			q.mu.Unlock()
			lock.Unlock()
			continue
		}
		token := q.tokenLocked(id, entry)
		cancelRequested := entry.cancelRequested
		attemptsRemain := entry.attempt < entry.maxAttempts
		q.mu.Unlock()
		switch {
		case cancelRequested:
			if _, err := q.terminalLocked(id, domain.StatusCanceled, "", "canceled after lease expiry", now); err != nil {
				q.mu.Lock()
				entry.busy = false
				q.mu.Unlock()
				lock.Unlock()
				return summary, err
			}
			q.mu.Lock()
			q.finishEntryLocked(entry, QueueDone, token)
			q.mu.Unlock()
			summary.Canceled++
		case attemptsRemain:
			if _, err := q.store.Update(id, func(job *domain.Job) error {
				job.Status = domain.StatusQueued
				job.StartedAt = nil
				job.FinishedAt = nil
				job.Error = "lease expired"
				return nil
			}); err != nil {
				q.mu.Lock()
				entry.busy = false
				q.mu.Unlock()
				lock.Unlock()
				return summary, err
			}
			q.mu.Lock()
			entry.state = QueueRetryWait
			entry.availableAt = now
			entry.owner = ""
			entry.expiresAt = time.Time{}
			entry.cancelRequested = false
			entry.busy = false
			q.mu.Unlock()
			summary.Retried++
		default:
			if _, err := q.terminalLocked(id, domain.StatusFailed, "", "lease expired; attempts exhausted", now); err != nil {
				q.mu.Lock()
				entry.busy = false
				q.mu.Unlock()
				lock.Unlock()
				return summary, err
			}
			q.mu.Lock()
			q.finishEntryLocked(entry, QueueDead, token)
			q.mu.Unlock()
			summary.Dead++
		}
		lock.Unlock()
	}
	return summary, nil
}

func (q *LocalQueueStore) Stats(ctx context.Context) (QueueStats, error) {
	if err := contextError(ctx); err != nil {
		return QueueStats{}, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.backendNow()
	var stats QueueStats
	var oldest time.Time
	for _, entry := range q.entries {
		switch entry.state {
		case QueueAvailable:
			stats.Waiting++
			if oldest.IsZero() || entry.availableAt.Before(oldest) {
				oldest = entry.availableAt
			}
		case QueueLeased:
			stats.Leased++
		case QueueRetryWait:
			stats.RetryWaiting++
		case QueueDead:
			stats.Dead++
		}
	}
	if !oldest.IsZero() && oldest.Before(now) {
		stats.OldestAvailableAge = now.Sub(oldest)
	}
	return stats, nil
}

func (q *LocalQueueStore) Probe(ctx context.Context) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	return q.store.Probe()
}

func (q *LocalQueueStore) Workspace(ctx context.Context, id string) (string, error) {
	if err := contextError(ctx); err != nil {
		return "", err
	}
	return q.store.Workspace(id)
}

func (q *LocalQueueStore) AttemptWorkspace(ctx context.Context, id string, attempt uint32, generation uint64) (string, error) {
	if err := contextError(ctx); err != nil {
		return "", err
	}
	if attempt == 0 || generation == 0 {
		return "", errors.New("attempt workspace requires positive attempt and generation")
	}
	legacyPath, err := q.store.Workspace(id)
	if err != nil {
		return "", err
	}
	attemptDir := fmt.Sprintf("attempt-%d-generation-%d", attempt, generation)
	return filepath.Join(filepath.Dir(legacyPath), attemptDir, "worktree"), nil
}

func (q *LocalQueueStore) validateLeaseLocked(token LeaseToken, now time.Time, rejectCancellation bool) (*localQueueEntry, error) {
	entry := q.entries[token.JobID]
	if entry == nil {
		return nil, ErrLeaseLost
	}
	if entry.state == QueueDone || entry.state == QueueDead {
		return nil, ErrTerminal
	}
	if entry.state != QueueLeased || entry.owner != token.Owner || entry.generation != token.Generation || !entry.expiresAt.Equal(token.ExpiresAt) {
		return nil, ErrLeaseLost
	}
	if rejectCancellation && entry.cancelRequested {
		return nil, ErrCancelRequested
	}
	if !entry.expiresAt.After(now) {
		return nil, ErrLeaseLost
	}
	return entry, nil
}

func (q *LocalQueueStore) terminalLocked(id string, status domain.Status, result, message string, now time.Time) (domain.Job, error) {
	job, err := q.store.Update(id, func(current *domain.Job) error {
		if current.Status.Terminal() {
			return ErrTerminal
		}
		current.Status = status
		current.FinishedAt = &now
		current.Result = result
		current.Error = message
		return nil
	})
	if err != nil {
		return domain.Job{}, err
	}
	data, err := json.Marshal(map[string]string{"status": string(status)})
	if err != nil {
		return domain.Job{}, err
	}
	event := domain.Event{Seq: job.EventCount + 1, JobID: id, Type: "terminal", At: now, Data: data}
	if err := q.store.AppendEvent(event); err != nil {
		return domain.Job{}, err
	}
	return q.store.Get(id)
}

func (q *LocalQueueStore) finishEntryLocked(entry *localQueueEntry, state QueueState, token LeaseToken) {
	entry.state = state
	entry.busy = false
	entry.lastToken = token
	entry.owner = ""
	entry.expiresAt = time.Time{}
	entry.cancelRequested = false
}

func (q *LocalQueueStore) tokenLocked(id string, entry *localQueueEntry) LeaseToken {
	return LeaseToken{JobID: id, Owner: entry.owner, Generation: entry.generation, ExpiresAt: entry.expiresAt}
}

func (q *LocalQueueStore) waitingLocked() int {
	count := q.reserved
	for _, entry := range q.entries {
		if entry.state == QueueAvailable || entry.state == QueueRetryWait {
			count++
		}
	}
	return count
}

func (q *LocalQueueStore) jobLock(id string) *sync.Mutex {
	return &q.jobLocks[localStripe(id)]
}

func (q *LocalQueueStore) clearBusy(ids []string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, id := range ids {
		if entry := q.entries[id]; entry != nil {
			entry.busy = false
		}
	}
}

func (q *LocalQueueStore) backendNow() time.Time {
	return q.now().UTC()
}

func contextError(ctx context.Context) error {
	if ctx == nil {
		return errors.New("nil context")
	}
	return ctx.Err()
}

func equalToken(left, right LeaseToken) bool {
	return left.JobID == right.JobID && left.Owner == right.Owner && left.Generation == right.Generation && left.ExpiresAt.Equal(right.ExpiresAt)
}

func terminalOutcome(status domain.Status) FailOutcome {
	if status == domain.StatusCanceled {
		return FailCanceled
	}
	return FailDead
}

func boundedQueueText(message string) string {
	if len(message) > 1024 {
		return message[:1024]
	}
	return message
}

func localStripe(value string) uint8 {
	var result uint8
	for index := 0; index < len(value); index++ {
		result = result*33 ^ value[index]
	}
	return result
}

var _ QueueStore = (*LocalQueueStore)(nil)
