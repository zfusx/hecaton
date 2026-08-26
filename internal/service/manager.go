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
	LeaseDuration   time.Duration
	HeartbeatPeriod time.Duration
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
	queueStore store.QueueStore
	workspaces WorkspaceProvider
	runner     Runner
	opts       Options
	wake       chan struct{}
	owner      string
	initErr    error

	startOnce sync.Once
	stopOnce  sync.Once
	rootCtx   context.Context
	stopRoot  context.CancelFunc
	wg        sync.WaitGroup
	stopping  atomic.Bool

	runMu           sync.Mutex
	cancels         map[string]context.CancelFunc
	cancelRequested map[string]bool

	subMu sync.Mutex
	subs  map[string]map[chan domain.Event]struct{}

	submitted atomic.Uint64
	succeeded atomic.Uint64
	failed    atomic.Uint64
	canceled  atomic.Uint64
	rejected  atomic.Uint64
	running   atomic.Int64
}

type WorkspaceProvider interface {
	AttemptWorkspace(context.Context, string, uint32, uint64) (string, error)
}

func NewManager(jobStore store.Store, jobRunner Runner, opts Options) *Manager {
	queueStore, err := store.OpenLocalQueueStore(jobStore, store.LocalQueueOptions{DefaultMaxAttempts: 1})
	return newManager(queueStore, queueStore, jobRunner, opts, err)
}

func NewQueueManager(queueStore store.QueueStore, workspaces WorkspaceProvider, jobRunner Runner, opts Options) *Manager {
	return newManager(queueStore, workspaces, jobRunner, opts, nil)
}

func newManager(queueStore store.QueueStore, workspaces WorkspaceProvider, jobRunner Runner, opts Options, initErr error) *Manager {
	if opts.MaxEventsPerJob == 0 {
		opts.MaxEventsPerJob = 10000
	}
	if opts.LeaseDuration == 0 {
		opts.LeaseDuration = 2 * time.Minute
	}
	if opts.HeartbeatPeriod == 0 {
		opts.HeartbeatPeriod = 30 * time.Second
	}
	if queueStore == nil {
		initErr = errors.Join(initErr, errors.New("manager requires a queue store"))
	}
	if workspaces == nil {
		initErr = errors.Join(initErr, errors.New("manager requires a workspace provider"))
	}
	if jobRunner == nil {
		initErr = errors.Join(initErr, errors.New("manager requires a runner"))
	}
	if opts.Workers <= 0 || opts.QueueCapacity <= 0 {
		initErr = errors.Join(initErr, errors.New("manager requires positive workers and queue capacity"))
	}
	if opts.HeartbeatPeriod <= 0 || opts.LeaseDuration < 3*opts.HeartbeatPeriod {
		initErr = errors.Join(initErr, errors.New("lease duration must be at least three heartbeat periods"))
	}
	owner, ownerErr := newID()
	if ownerErr != nil {
		initErr = errors.Join(initErr, fmt.Errorf("generate worker owner: %w", ownerErr))
	}
	return &Manager{
		queueStore:      queueStore,
		workspaces:      workspaces,
		runner:          jobRunner,
		opts:            opts,
		wake:            make(chan struct{}, 1),
		owner:           owner,
		initErr:         initErr,
		cancels:         make(map[string]context.CancelFunc),
		cancelRequested: make(map[string]bool),
		subs:            make(map[string]map[chan domain.Event]struct{}),
	}
}

func (m *Manager) Start(parent context.Context) error {
	var startErr error
	m.startOnce.Do(func() {
		if m.initErr != nil {
			startErr = m.initErr
			return
		}
		if parent == nil {
			startErr = errors.New("manager requires a parent context")
			return
		}
		stats, err := m.queueStore.Stats(parent)
		if err != nil {
			startErr = fmt.Errorf("inspect queue: %w", err)
			return
		}
		pending := stats.Waiting + stats.RetryWaiting
		if pending > m.opts.QueueCapacity {
			startErr = fmt.Errorf("%d persisted jobs exceed queue capacity %d", pending, m.opts.QueueCapacity)
			return
		}
		m.rootCtx, m.stopRoot = context.WithCancel(parent)
		for worker := 0; worker < m.opts.Workers; worker++ {
			m.wg.Add(1)
			go m.worker()
		}
		m.notifyWorkers()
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
	createdJob, created, err := m.queueStore.Enqueue(m.operationContext(), store.EnqueueRequest{
		Job: job, MaxAttempts: 1,
	}, store.Admission{WaitingCapacity: m.opts.QueueCapacity})
	if err != nil {
		if errors.Is(err, store.ErrQueueFull) || m.stopping.Load() && errors.Is(err, context.Canceled) {
			m.rejected.Add(1)
			return domain.Job{}, false, ErrQueueFull
		}
		return domain.Job{}, false, err
	}
	if !created {
		return createdJob, false, nil
	}
	m.submitted.Add(1)
	m.notifyWorkers()
	return createdJob, true, nil
}

func (m *Manager) Get(id string) (domain.Job, error) {
	return m.queueStore.Get(m.operationContext(), id)
}

func (m *Manager) Cancel(id string) (domain.Job, bool, error) {
	before, err := m.Get(id)
	if err != nil {
		return domain.Job{}, false, err
	}
	result, err := m.queueStore.Cancel(m.operationContext(), id)
	if err != nil {
		return domain.Job{}, false, err
	}
	if result.Requested {
		m.runMu.Lock()
		m.cancelRequested[id] = true
		if cancel := m.cancels[id]; cancel != nil {
			cancel()
		}
		m.runMu.Unlock()
		return result.Job, false, nil
	}
	if !result.AlreadyTerminal && result.Job.Status == domain.StatusCanceled {
		m.canceled.Add(1)
		m.publishSince(id, before.EventCount)
	}
	return result.Job, result.AlreadyTerminal, nil
}

func (m *Manager) EventsAfter(id string, after uint64) ([]domain.Event, error) {
	return m.queueStore.EventsAfter(m.operationContext(), id, after)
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
	if err := m.queueStore.Probe(m.operationContext()); err != nil {
		return fmt.Errorf("data store: %w", err)
	}
	if err := m.runner.Ready(); err != nil {
		return fmt.Errorf("Codex binary: %w", err)
	}
	return nil
}

func (m *Manager) Counters() Counters {
	queueDepth := 0
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	if stats, err := m.queueStore.Stats(ctx); err == nil {
		queueDepth = stats.Waiting + stats.RetryWaiting
	}
	cancel()
	return Counters{
		Submitted:   m.submitted.Load(),
		Succeeded:   m.succeeded.Load(),
		Failed:      m.failed.Load(),
		Canceled:    m.canceled.Load(),
		Rejected:    m.rejected.Load(),
		Running:     m.running.Load(),
		QueueDepth:  queueDepth,
		WorkerSlots: m.opts.Workers,
	}
}

func (m *Manager) worker() {
	defer m.wg.Done()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if m.claimAndExecute() {
			continue
		}
		select {
		case <-m.rootCtx.Done():
			return
		case <-m.wake:
		case <-ticker.C:
		}
	}
}

func (m *Manager) claimAndExecute() bool {
	if m.rootCtx.Err() != nil {
		return false
	}
	_, _ = m.queueStore.RecoverExpired(m.rootCtx, m.opts.Workers)
	claims, err := m.queueStore.Claim(m.rootCtx, m.owner, 1, m.opts.LeaseDuration)
	if err != nil || len(claims) == 0 {
		return false
	}
	m.execute(claims[0])
	return true
}

func (m *Manager) execute(claim store.Claim) {
	job := claim.Job
	id := job.ID
	m.running.Add(1)
	defer m.running.Add(-1)

	ctx, cancel := context.WithTimeout(m.rootCtx, m.opts.JobTimeout)
	guard := &leaseGuard{token: claim.Token}
	m.runMu.Lock()
	m.cancels[id] = cancel
	requestedBeforeStart := m.cancelRequested[id]
	if !requestedBeforeStart {
		m.cancelRequested[id] = false
	}
	m.runMu.Unlock()
	if requestedBeforeStart {
		cancel()
	}
	defer func() {
		cancel()
		m.runMu.Lock()
		delete(m.cancels, id)
		delete(m.cancelRequested, id)
		m.runMu.Unlock()
	}()
	heartbeatCtx, stopHeartbeat := context.WithCancel(m.rootCtx)
	heartbeatDone := make(chan error, 1)
	go func() {
		heartbeatDone <- m.heartbeat(heartbeatCtx, guard, cancel)
	}()

	workspace, err := m.workspaces.AttemptWorkspace(ctx, id, claim.Attempt, claim.Token.Generation)
	if err == nil {
		err = prepareWorkspace(workspace, m.opts.JobTemplateDir)
	}
	var result string
	if err == nil {
		result, err = m.runner.Run(ctx, job, workspace, func(data json.RawMessage) error {
			current, getErr := m.queueStore.Get(ctx, id)
			if getErr != nil {
				return getErr
			}
			if current.EventCount >= m.opts.MaxEventsPerJob {
				return errors.New("job event limit exceeded")
			}
			return guard.withToken(func(token store.LeaseToken) error {
				event, appendErr := m.queueStore.AppendEvent(ctx, token, store.EventInput{Type: "codex", Data: data})
				if appendErr == nil {
					m.publish(event)
				} else if errors.Is(appendErr, store.ErrLeaseLost) || errors.Is(appendErr, store.ErrCancelRequested) || errors.Is(appendErr, store.ErrTerminal) {
					cancel()
				}
				return appendErr
			})
		})
	}
	stopHeartbeat()
	heartbeatErr := <-heartbeatDone
	m.finish(claim, guard, result, err, ctx.Err(), heartbeatErr)
}

func (m *Manager) heartbeat(ctx context.Context, guard *leaseGuard, cancelRun context.CancelFunc) error {
	ticker := time.NewTicker(m.opts.HeartbeatPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			err := guard.withToken(func(token store.LeaseToken) error {
				renewed, renewErr := m.queueStore.Heartbeat(ctx, token, m.opts.LeaseDuration)
				if renewErr == nil {
					guard.token = renewed
				}
				return renewErr
			})
			if err != nil {
				cancelRun()
				return err
			}
		}
	}
}

func (m *Manager) finish(claim store.Claim, guard *leaseGuard, result string, runErr, contextErr, heartbeatErr error) {
	if m.stopping.Load() && errors.Is(contextErr, context.Canceled) {
		return
	}
	if errors.Is(heartbeatErr, store.ErrLeaseLost) || errors.Is(heartbeatErr, store.ErrTerminal) {
		return
	}
	m.runMu.Lock()
	requested := m.cancelRequested[claim.Job.ID] || errors.Is(heartbeatErr, store.ErrCancelRequested)
	m.runMu.Unlock()
	ctx := m.operationContext()
	before, _ := m.queueStore.Get(ctx, claim.Job.ID)
	var updated domain.Job
	err := guard.withToken(func(token store.LeaseToken) error {
		var finishErr error
		switch {
		case requested || errors.Is(contextErr, context.Canceled):
			var failed store.FailResult
			failed, finishErr = m.queueStore.Fail(ctx, token, store.Failure{Class: store.FailureCanceled, Code: "canceled", Message: "canceled"})
			updated = failed.Job
		case errors.Is(contextErr, context.DeadlineExceeded):
			var failed store.FailResult
			failed, finishErr = m.queueStore.Fail(ctx, token, store.Failure{Class: store.FailurePermanent, Code: "timeout", Message: "job timed out"})
			updated = failed.Job
		case runErr != nil:
			var failed store.FailResult
			failed, finishErr = m.queueStore.Fail(ctx, token, store.Failure{Class: store.FailurePermanent, Code: "runner", Message: boundedError(runErr)})
			updated = failed.Job
		default:
			updated, finishErr = m.queueStore.Complete(ctx, token, store.Completion{Result: result})
			if errors.Is(finishErr, store.ErrCancelRequested) {
				var failed store.FailResult
				failed, finishErr = m.queueStore.Fail(ctx, token, store.Failure{Class: store.FailureCanceled, Code: "canceled", Message: "canceled"})
				updated = failed.Job
			}
		}
		return finishErr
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
	m.publishSince(updated.ID, before.EventCount)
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

func (m *Manager) publishSince(id string, after uint64) {
	events, err := m.queueStore.EventsAfter(m.operationContext(), id, after)
	if err != nil {
		return
	}
	for _, event := range events {
		m.publish(event)
	}
}

func (m *Manager) notifyWorkers() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

func (m *Manager) operationContext() context.Context {
	if m.rootCtx != nil {
		return m.rootCtx
	}
	return context.Background()
}

type leaseGuard struct {
	mu    sync.Mutex
	token store.LeaseToken
}

func (g *leaseGuard) withToken(operation func(store.LeaseToken) error) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return operation(g.token)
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
