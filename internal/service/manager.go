package service

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/zfusx/hecaton/internal/domain"
	"github.com/zfusx/hecaton/internal/store"
)

var (
	ErrQueueFull      = errors.New("job queue is full")
	ErrInvalidRequest = errors.New("invalid job request")
)

type Runner interface {
	Run(context.Context, domain.Job, string, func(json.RawMessage) error) (string, error)
	Ready() error
}

type Options struct {
	Workers         int
	QueueCapacity   int
	JobTimeout      time.Duration
	PromptMaxBytes  int64
	MaxEventsPerJob uint64
	JobTemplateDir  string
}

type Counters struct {
	Submitted   uint64 `json:"submitted"`
	Succeeded   uint64 `json:"succeeded"`
	Failed      uint64 `json:"failed"`
	Canceled    uint64 `json:"canceled"`
	Rejected    uint64 `json:"rejected"`
	Running     int64  `json:"running"`
	QueueDepth  int    `json:"queue_depth"`
	WorkerSlots int    `json:"worker_slots"`
}

type Manager struct {
	store      store.Store
	runner     Runner
	opts       Options
	queue      chan string
	queueSlots chan struct{}

	startOnce sync.Once
	stopOnce  sync.Once
	rootCtx   context.Context
	stopRoot  context.CancelFunc
	wg        sync.WaitGroup
	stopping  atomic.Bool

	idempotencyLocks [256]sync.Mutex
	terminalLocks    [256]sync.RWMutex
	runMu            sync.Mutex
	cancels          map[string]context.CancelFunc
	cancelRequested  map[string]bool

	subMu sync.Mutex
	subs  map[string]map[chan domain.Event]struct{}

	submitted atomic.Uint64
	succeeded atomic.Uint64
	failed    atomic.Uint64
	canceled  atomic.Uint64
	rejected  atomic.Uint64
	running   atomic.Int64
}

func NewManager(jobStore store.Store, jobRunner Runner, opts Options) *Manager {
	if opts.MaxEventsPerJob == 0 {
		opts.MaxEventsPerJob = 10000
	}
	return &Manager{
		store:           jobStore,
		runner:          jobRunner,
		opts:            opts,
		queue:           make(chan string, opts.QueueCapacity),
		queueSlots:      make(chan struct{}, opts.QueueCapacity),
		cancels:         make(map[string]context.CancelFunc),
		cancelRequested: make(map[string]bool),
		subs:            make(map[string]map[chan domain.Event]struct{}),
	}
}

func (m *Manager) Start(parent context.Context) error {
	var startErr error
	m.startOnce.Do(func() {
		pending := m.store.Nonterminal()
		if len(pending) > cap(m.queue) {
			startErr = fmt.Errorf("%d persisted jobs exceed queue capacity %d", len(pending), cap(m.queue))
			return
		}
		for i := range pending {
			if pending[i].Status == domain.StatusRunning {
				updated, err := m.store.Update(pending[i].ID, func(job *domain.Job) error {
					job.Status = domain.StatusQueued
					job.StartedAt = nil
					job.Error = ""
					return nil
				})
				if err != nil {
					startErr = fmt.Errorf("recover job %s: %w", pending[i].ID, err)
					return
				}
				pending[i] = updated
			}
		}
		m.rootCtx, m.stopRoot = context.WithCancel(parent)
		for worker := 0; worker < m.opts.Workers; worker++ {
			m.wg.Add(1)
			go m.worker()
		}
		for _, job := range pending {
			m.queueSlots <- struct{}{}
			m.queue <- job.ID
		}
	})
	return startErr
}

func (m *Manager) Stop() {
	m.stopOnce.Do(func() {
		m.stopping.Store(true)
		if m.stopRoot != nil {
			m.stopRoot()
		}
		m.wg.Wait()
	})
}

func (m *Manager) Submit(request domain.SubmitRequest) (domain.Job, bool, error) {
	request, requestHash, err := m.validate(request)
	if err != nil {
		return domain.Job{}, false, err
	}
	if request.IdempotencyKey != "" {
		lock := &m.idempotencyLocks[stripe(request.IdempotencyKey)]
		lock.Lock()
		defer lock.Unlock()
	}
	if existing, found, err := m.store.FindIdempotency(request.IdempotencyKey, requestHash); found || err != nil {
		return existing, false, err
	}
	if m.stopping.Load() {
		m.rejected.Add(1)
		return domain.Job{}, false, ErrQueueFull
	}
	select {
	case m.queueSlots <- struct{}{}:
	default:
		m.rejected.Add(1)
		return domain.Job{}, false, ErrQueueFull
	}
	reserved := true
	defer func() {
		if reserved {
			<-m.queueSlots
		}
	}()
	if m.stopping.Load() {
		m.rejected.Add(1)
		return domain.Job{}, false, ErrQueueFull
	}
	id, err := newID()
	if err != nil {
		return domain.Job{}, false, fmt.Errorf("generate job id: %w", err)
	}
	job := domain.Job{
		ID:             id,
		Status:         domain.StatusQueued,
		Prompt:         request.Prompt,
		Model:          request.Model,
		Sandbox:        request.Sandbox,
		IdempotencyKey: request.IdempotencyKey,
		RequestHash:    requestHash,
		CreatedAt:      time.Now().UTC(),
	}
	createdJob, created, err := m.store.Create(job)
	if err != nil {
		return domain.Job{}, false, err
	}
	if !created {
		return createdJob, false, nil
	}
	m.queue <- createdJob.ID
	reserved = false
	m.submitted.Add(1)
	return createdJob, true, nil
}

func (m *Manager) Get(id string) (domain.Job, error) {
	lock := &m.terminalLocks[stripe(id)]
	lock.RLock()
	defer lock.RUnlock()
	return m.store.Get(id)
}

func (m *Manager) Cancel(id string) (domain.Job, bool, error) {
	job, err := m.Get(id)
	if err != nil {
		return domain.Job{}, false, err
	}
	if job.Status.Terminal() {
		return job, true, nil
	}
	if job.Status == domain.StatusQueued {
		lock := &m.terminalLocks[stripe(id)]
		lock.Lock()
		now := time.Now().UTC()
		updated, updateErr := m.store.Update(id, func(current *domain.Job) error {
			if current.Status != domain.StatusQueued {
				return nil
			}
			current.Status = domain.StatusCanceled
			current.FinishedAt = &now
			current.Error = "canceled before execution"
			return nil
		})
		if updateErr != nil {
			lock.Unlock()
			return domain.Job{}, false, updateErr
		}
		if updated.Status == domain.StatusCanceled {
			m.canceled.Add(1)
			m.publishTerminal(updated)
			updated, _ = m.store.Get(id)
			lock.Unlock()
			return updated, false, nil
		}
		lock.Unlock()
	}
	m.runMu.Lock()
	m.cancelRequested[id] = true
	if cancel := m.cancels[id]; cancel != nil {
		cancel()
	}
	m.runMu.Unlock()
	updated, getErr := m.store.Get(id)
	return updated, false, getErr
}

func (m *Manager) EventsAfter(id string, after uint64) ([]domain.Event, error) {
	return m.store.EventsAfter(id, after)
}

func (m *Manager) Subscribe(id string) (<-chan domain.Event, func()) {
	channel := make(chan domain.Event, 64)
	m.subMu.Lock()
	if m.subs[id] == nil {
		m.subs[id] = make(map[chan domain.Event]struct{})
	}
	m.subs[id][channel] = struct{}{}
	m.subMu.Unlock()
	return channel, func() {
		m.subMu.Lock()
		delete(m.subs[id], channel)
		if len(m.subs[id]) == 0 {
			delete(m.subs, id)
		}
		m.subMu.Unlock()
	}
}

func (m *Manager) Ready() error {
	if err := m.store.Probe(); err != nil {
		return fmt.Errorf("data store: %w", err)
	}
	if err := m.runner.Ready(); err != nil {
		return fmt.Errorf("Codex binary: %w", err)
	}
	return nil
}

func (m *Manager) Counters() Counters {
	return Counters{
		Submitted:   m.submitted.Load(),
		Succeeded:   m.succeeded.Load(),
		Failed:      m.failed.Load(),
		Canceled:    m.canceled.Load(),
		Rejected:    m.rejected.Load(),
		Running:     m.running.Load(),
		QueueDepth:  len(m.queue),
		WorkerSlots: m.opts.Workers,
	}
}

func (m *Manager) worker() {
	defer m.wg.Done()
	for {
		select {
		case <-m.rootCtx.Done():
			return
		default:
		}
		select {
		case <-m.rootCtx.Done():
			return
		case id := <-m.queue:
			<-m.queueSlots
			m.execute(id)
		}
	}
}

func (m *Manager) execute(id string) {
	job, err := m.store.Get(id)
	if err != nil || job.Status != domain.StatusQueued {
		return
	}
	now := time.Now().UTC()
	job, err = m.store.Update(id, func(current *domain.Job) error {
		if current.Status != domain.StatusQueued {
			return errors.New("job is no longer queued")
		}
		current.Status = domain.StatusRunning
		current.StartedAt = &now
		current.FinishedAt = nil
		current.Error = ""
		return nil
	})
	if err != nil {
		return
	}
	m.running.Add(1)
	defer m.running.Add(-1)

	ctx, cancel := context.WithTimeout(m.rootCtx, m.opts.JobTimeout)
	m.runMu.Lock()
	m.cancels[id] = cancel
	m.cancelRequested[id] = false
	m.runMu.Unlock()
	defer func() {
		cancel()
		m.runMu.Lock()
		delete(m.cancels, id)
		delete(m.cancelRequested, id)
		m.runMu.Unlock()
	}()

	workspace, err := m.store.Workspace(id)
	if err == nil {
		err = prepareWorkspace(workspace, m.opts.JobTemplateDir)
	}
	var result string
	if err == nil {
		result, err = m.runner.Run(ctx, job, workspace, func(data json.RawMessage) error {
			current, getErr := m.store.Get(id)
			if getErr != nil {
				return getErr
			}
			if current.EventCount >= m.opts.MaxEventsPerJob {
				return errors.New("job event limit exceeded")
			}
			event := domain.Event{
				Seq:   current.EventCount + 1,
				JobID: id,
				Type:  "codex",
				At:    time.Now().UTC(),
				Data:  append(json.RawMessage(nil), data...),
			}
			if appendErr := m.store.AppendEvent(event); appendErr != nil {
				return appendErr
			}
			m.publish(event)
			return nil
		})
	}
	m.finish(id, result, err, ctx.Err())
}

func (m *Manager) finish(id, result string, runErr, contextErr error) {
	if m.stopping.Load() && errors.Is(contextErr, context.Canceled) {
		_, _ = m.store.Update(id, func(job *domain.Job) error {
			job.Status = domain.StatusQueued
			job.StartedAt = nil
			job.FinishedAt = nil
			job.Error = ""
			return nil
		})
		return
	}
	m.runMu.Lock()
	requested := m.cancelRequested[id]
	m.runMu.Unlock()
	lock := &m.terminalLocks[stripe(id)]
	lock.Lock()
	defer lock.Unlock()
	now := time.Now().UTC()
	updated, err := m.store.Update(id, func(job *domain.Job) error {
		job.FinishedAt = &now
		switch {
		case requested || errors.Is(contextErr, context.Canceled):
			job.Status = domain.StatusCanceled
			job.Error = "canceled"
		case errors.Is(contextErr, context.DeadlineExceeded):
			job.Status = domain.StatusFailed
			job.Error = "job timed out"
		case runErr != nil:
			job.Status = domain.StatusFailed
			job.Error = boundedError(runErr)
		default:
			job.Status = domain.StatusSucceeded
			job.Result = result
			job.Error = ""
		}
		return nil
	})
	if err != nil {
		return
	}
	switch updated.Status {
	case domain.StatusSucceeded:
		m.succeeded.Add(1)
	case domain.StatusFailed:
		m.failed.Add(1)
	case domain.StatusCanceled:
		m.canceled.Add(1)
	}
	m.publishTerminal(updated)
}

func (m *Manager) publish(event domain.Event) {
	m.subMu.Lock()
	defer m.subMu.Unlock()
	for channel := range m.subs[event.JobID] {
		select {
		case channel <- event:
		default:
			delete(m.subs[event.JobID], channel)
		}
	}
}

func (m *Manager) publishTerminal(job domain.Job) {
	data, _ := json.Marshal(map[string]string{"status": string(job.Status)})
	event := domain.Event{
		Seq: job.EventCount + 1, JobID: job.ID, Type: "terminal", At: time.Now().UTC(), Data: data,
	}
	if err := m.store.AppendEvent(event); err == nil {
		m.publish(event)
	}
}

func (m *Manager) validate(request domain.SubmitRequest) (domain.SubmitRequest, string, error) {
	if !utf8.ValidString(request.Prompt) || strings.TrimSpace(request.Prompt) == "" {
		return request, "", fmt.Errorf("%w: prompt must be nonblank UTF-8", ErrInvalidRequest)
	}
	if int64(len(request.Prompt)) > m.opts.PromptMaxBytes {
		return request, "", fmt.Errorf("%w: prompt exceeds size limit", ErrInvalidRequest)
	}
	if request.Sandbox == "" {
		request.Sandbox = "workspace-write"
	}
	if request.Sandbox != "read-only" && request.Sandbox != "workspace-write" {
		return request, "", fmt.Errorf("%w: unsupported sandbox", ErrInvalidRequest)
	}
	if request.Model != "" && (!asciiToken(request.Model, 128) || strings.HasPrefix(request.Model, "-")) {
		return request, "", fmt.Errorf("%w: invalid model", ErrInvalidRequest)
	}
	if request.IdempotencyKey != "" && !visibleASCII(request.IdempotencyKey, 128) {
		return request, "", fmt.Errorf("%w: invalid idempotency key", ErrInvalidRequest)
	}
	payload, _ := json.Marshal(struct {
		Prompt  string `json:"prompt"`
		Model   string `json:"model"`
		Sandbox string `json:"sandbox"`
	}{request.Prompt, request.Model, request.Sandbox})
	hash := sha256.Sum256(payload)
	return request, hex.EncodeToString(hash[:]), nil
}

func newID() (string, error) {
	buffer := make([]byte, 16)
	if _, err := rand.Read(buffer); err != nil {
		return "", err
	}
	return hex.EncodeToString(buffer), nil
}

func visibleASCII(value string, max int) bool {
	if len(value) == 0 || len(value) > max {
		return false
	}
	for _, char := range []byte(value) {
		if char < 33 || char > 126 {
			return false
		}
	}
	return true
}

func asciiToken(value string, max int) bool {
	if len(value) == 0 || len(value) > max {
		return false
	}
	for _, char := range []byte(value) {
		if char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' {
			continue
		}
		if char != '.' && char != '_' && char != ':' && char != '-' {
			return false
		}
	}
	return true
}

func boundedError(err error) string {
	message := err.Error()
	if len(message) > 1024 {
		message = message[:1024]
	}
	return message
}

func stripe(value string) uint8 {
	var result uint8
	for index := 0; index < len(value); index++ {
		result = result*33 ^ value[index]
	}
	return result
}
