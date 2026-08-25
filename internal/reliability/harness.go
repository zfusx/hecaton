package reliability

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zfusx/hecaton/internal/capacity"
	"github.com/zfusx/hecaton/internal/domain"
	"github.com/zfusx/hecaton/internal/httpapi"
	"github.com/zfusx/hecaton/internal/service"
	"github.com/zfusx/hecaton/internal/store"
)

const syntheticGatewayToken = "reliability-harness-token"

type Profile struct {
	Name                string        `json:"name"`
	BaselineJobs        int           `json:"baseline_jobs"`
	BaselineClients     []int         `json:"baseline_clients"`
	OverloadAttempts    int           `json:"overload_attempts"`
	OverloadClients     int           `json:"overload_clients"`
	OverloadWorkers     int           `json:"overload_workers"`
	OverloadQueue       int           `json:"overload_queue"`
	EventJobs           int           `json:"event_jobs"`
	EventsPerJob        int           `json:"events_per_job"`
	SSEReconnects       int           `json:"sse_reconnects"`
	IdempotencyAttempts int           `json:"idempotency_attempts"`
	CancelJobs          int           `json:"cancel_jobs"`
	RestartJobs         int           `json:"restart_jobs"`
	SoakDuration        time.Duration `json:"soak_duration"`
	SoakBatch           int           `json:"soak_batch"`
}

func ExploratoryProfile() Profile {
	return Profile{
		Name:                "exploratory",
		BaselineJobs:        500,
		BaselineClients:     []int{1, 16, 64, 256},
		OverloadAttempts:    2_000,
		OverloadClients:     256,
		OverloadWorkers:     4,
		OverloadQueue:       256,
		EventJobs:           250,
		EventsPerJob:        100,
		SSEReconnects:       250,
		IdempotencyAttempts: 1_000,
		CancelJobs:          1_000,
		RestartJobs:         500,
		SoakDuration:        2 * time.Minute,
		SoakBatch:           100,
	}
}

func CertificateAProfile() Profile {
	return Profile{
		Name:                "certificate-a",
		BaselineJobs:        50_000,
		BaselineClients:     []int{1, 16, 64, 256},
		OverloadAttempts:    10_000,
		OverloadClients:     256,
		OverloadWorkers:     4,
		OverloadQueue:       256,
		EventJobs:           5_000,
		EventsPerJob:        100,
		SSEReconnects:       1_000,
		IdempotencyAttempts: 1_000,
		CancelJobs:          10_000,
		RestartJobs:         1_000,
		SoakDuration:        2 * time.Hour,
		SoakBatch:           500,
	}
}

type Latency struct {
	Samples int     `json:"samples"`
	P50MS   float64 `json:"p50_ms"`
	P95MS   float64 `json:"p95_ms"`
	P99MS   float64 `json:"p99_ms"`
	MaxMS   float64 `json:"max_ms"`
}

type ResourceSample struct {
	At             time.Time `json:"at"`
	Phase          string    `json:"phase"`
	HeapAllocBytes uint64    `json:"heap_alloc_bytes"`
	HeapInuseBytes uint64    `json:"heap_inuse_bytes"`
	Goroutines     int       `json:"goroutines"`
	OpenFiles      int       `json:"open_files"`
}

type PhaseResult struct {
	Name              string         `json:"name"`
	StartedAt         time.Time      `json:"started_at"`
	DurationMS        int64          `json:"duration_ms"`
	Attempted         int            `json:"attempted"`
	Accepted          int            `json:"accepted"`
	Rejected          int            `json:"rejected"`
	Succeeded         int            `json:"succeeded"`
	Failed            int            `json:"failed"`
	Canceled          int            `json:"canceled"`
	UniqueJobs        int            `json:"unique_jobs"`
	RunnerInvocations uint64         `json:"runner_invocations"`
	EventsAudited     uint64         `json:"events_audited"`
	SubmitLatency     Latency        `json:"submit_latency"`
	ActionLatency     Latency        `json:"action_latency,omitempty"`
	RecoveryMS        int64          `json:"recovery_ms,omitempty"`
	ResourceStart     ResourceSample `json:"resource_start"`
	ResourceEnd       ResourceSample `json:"resource_end"`
	Passed            bool           `json:"passed"`
	Failures          []string       `json:"failures,omitempty"`
}

type Environment struct {
	Hostname string `json:"hostname"`
	OS       string `json:"os"`
	Arch     string `json:"arch"`
	CPUs     int    `json:"cpus"`
	Go       string `json:"go"`
}

type Report struct {
	RunID               string        `json:"run_id"`
	Scope               string        `json:"scope"`
	Profile             Profile       `json:"profile"`
	Environment         Environment   `json:"environment"`
	StartedAt           time.Time     `json:"started_at"`
	FinishedAt          time.Time     `json:"finished_at"`
	DurationMS          int64         `json:"duration_ms"`
	Passed              bool          `json:"passed"`
	CertificateEligible bool          `json:"certificate_eligible"`
	Phases              []PhaseResult `json:"phases"`
	UnmetExternalGates  []string      `json:"unmet_external_gates"`
}

type fakeRunner struct {
	delay       time.Duration
	events      int
	gate        <-chan struct{}
	invocations atomic.Uint64
	active      atomic.Int64
	peak        atomic.Int64
}

func (r *fakeRunner) Run(ctx context.Context, job domain.Job, _ string, emit func(json.RawMessage) error) (string, error) {
	r.invocations.Add(1)
	active := r.active.Add(1)
	defer r.active.Add(-1)
	for {
		peak := r.peak.Load()
		if active <= peak || r.peak.CompareAndSwap(peak, active) {
			break
		}
	}
	if r.gate != nil {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-r.gate:
		}
	}
	if r.delay > 0 {
		timer := time.NewTimer(r.delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-timer.C:
		}
	}
	for index := 1; index <= r.events; index++ {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		default:
		}
		payload, _ := json.Marshal(map[string]any{"kind": "fake", "ordinal": index})
		if err := emit(payload); err != nil {
			return "", err
		}
	}
	return "fake completed: " + job.ID, nil
}

func (r *fakeRunner) Ready() error { return nil }

type testEnvironment struct {
	manager *service.Manager
	runner  *fakeRunner
	server  *httptest.Server
	client  *http.Client
	cancel  context.CancelFunc
	root    string
}

func newTestEnvironment(parent context.Context, root string, workers, queueCapacity, maxEvents int, runner *fakeRunner) (*testEnvironment, error) {
	jobStore, err := store.Open(root)
	if err != nil {
		return nil, err
	}
	manager := service.NewManager(jobStore, runner, service.Options{
		Workers:         workers,
		QueueCapacity:   queueCapacity,
		JobTimeout:      30 * time.Second,
		PromptMaxBytes:  32 * 1024,
		MaxEventsPerJob: uint64(maxEvents),
	})
	rootContext, cancel := context.WithCancel(parent)
	if err := manager.Start(rootContext); err != nil {
		cancel()
		return nil, err
	}
	api := httpapi.New(manager, httpapi.Options{
		GatewayToken:   syntheticGatewayToken,
		PromptMaxBytes: 32 * 1024,
		Capacity: capacity.Input{
			WorkerSlots: workers,
		},
		Logger: log.New(io.Discard, "", 0),
	})
	server := httptest.NewServer(api.Handler())
	transport := &http.Transport{
		MaxIdleConns:        1024,
		MaxIdleConnsPerHost: 1024,
		MaxConnsPerHost:     1024,
		IdleConnTimeout:     30 * time.Second,
	}
	return &testEnvironment{
		manager: manager,
		runner:  runner,
		server:  server,
		client:  &http.Client{Transport: transport, Timeout: 30 * time.Second},
		cancel:  cancel,
		root:    root,
	}, nil
}

func (e *testEnvironment) Close() {
	e.server.Close()
	e.manager.Stop()
	e.cancel()
	e.client.CloseIdleConnections()
}

type evidence struct {
	dir         string
	mu          sync.Mutex
	submissions *bufio.Writer
	jobs        *bufio.Writer
	events      *bufio.Writer
	latencies   *bufio.Writer
	resources   *bufio.Writer
	faults      *bufio.Writer
	files       []*os.File
}

func openEvidence(dir string) (*evidence, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	names := []string{"submissions.ndjson", "jobs-final.ndjson", "event-audit.ndjson", "latency.csv", "resource.csv", "faults.log"}
	files := make([]*os.File, 0, len(names))
	for _, name := range names {
		file, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			for _, opened := range files {
				_ = opened.Close()
			}
			return nil, err
		}
		files = append(files, file)
	}
	e := &evidence{
		dir:         dir,
		submissions: bufio.NewWriterSize(files[0], 128*1024),
		jobs:        bufio.NewWriterSize(files[1], 128*1024),
		events:      bufio.NewWriterSize(files[2], 128*1024),
		latencies:   bufio.NewWriterSize(files[3], 128*1024),
		resources:   bufio.NewWriterSize(files[4], 64*1024),
		faults:      bufio.NewWriterSize(files[5], 64*1024),
		files:       files,
	}
	_, _ = e.latencies.WriteString("phase,kind,status,latency_ms\n")
	_, _ = e.resources.WriteString("at,phase,heap_alloc_bytes,heap_inuse_bytes,goroutines,open_files\n")
	return e, nil
}

func (e *evidence) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	writers := []*bufio.Writer{e.submissions, e.jobs, e.events, e.latencies, e.resources, e.faults}
	var result error
	for _, writer := range writers {
		if err := writer.Flush(); err != nil && result == nil {
			result = err
		}
	}
	for _, file := range e.files {
		if err := file.Close(); err != nil && result == nil {
			result = err
		}
	}
	return result
}

func (e *evidence) submission(phase string, index, status int, jobID string, latency time.Duration, errText string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	record := map[string]any{"phase": phase, "index": index, "status": status, "job_id": jobID, "latency_ms": durationMS(latency)}
	if errText != "" {
		record["error"] = errText
	}
	data, _ := json.Marshal(record)
	_, _ = e.submissions.Write(append(data, '\n'))
	_, _ = fmt.Fprintf(e.latencies, "%s,submit,%d,%.3f\n", phase, status, durationMS(latency))
}

func (e *evidence) job(phase string, job domain.Job) {
	e.mu.Lock()
	defer e.mu.Unlock()
	record := map[string]any{
		"phase": phase, "job_id": job.ID, "status": job.Status, "event_count": job.EventCount,
		"created_at": job.CreatedAt, "started_at": job.StartedAt, "finished_at": job.FinishedAt,
	}
	data, _ := json.Marshal(record)
	_, _ = e.jobs.Write(append(data, '\n'))
}

func (e *evidence) eventAudit(phase, jobID string, count uint64, terminal int, contiguous bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	record := map[string]any{"phase": phase, "job_id": jobID, "events": count, "terminal_events": terminal, "contiguous": contiguous}
	data, _ := json.Marshal(record)
	_, _ = e.events.Write(append(data, '\n'))
}

func (e *evidence) actionLatency(phase, kind string, status int, latency time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, _ = fmt.Fprintf(e.latencies, "%s,%s,%d,%.3f\n", phase, kind, status, durationMS(latency))
}

func (e *evidence) resource(sample ResourceSample) {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, _ = fmt.Fprintf(e.resources, "%s,%s,%d,%d,%d,%d\n", sample.At.Format(time.RFC3339Nano), sample.Phase,
		sample.HeapAllocBytes, sample.HeapInuseBytes, sample.Goroutines, sample.OpenFiles)
}

func (e *evidence) fault(format string, args ...any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, _ = fmt.Fprintf(e.faults, format+"\n", args...)
}

type submitOutcome struct {
	status  int
	job     domain.Job
	latency time.Duration
	err     error
}

func Run(ctx context.Context, profile Profile, outputDir string) (Report, error) {
	if err := validateProfile(profile); err != nil {
		return Report{}, err
	}
	hostname, _ := os.Hostname()
	started := time.Now().UTC()
	report := Report{
		RunID:     filepath.Base(outputDir),
		Scope:     "deterministic single-node control-plane validation with fake Codex",
		Profile:   profile,
		StartedAt: started,
		Environment: Environment{
			Hostname: hostname,
			OS:       runtime.GOOS,
			Arch:     runtime.GOARCH,
			CPUs:     runtime.NumCPU(),
			Go:       runtime.Version(),
		},
		UnmetExternalGates: []string{
			"real Codex capacity requires an approved model budget and quota",
			"SIGKILL/host reboot faults require a disposable service process or host",
			"Gitleaks and TruffleHog remain unavailable on this host",
		},
	}
	if profile.SoakDuration < 2*time.Hour {
		report.UnmetExternalGates = append(report.UnmetExternalGates, "the two-hour Certificate A soak was not run")
	}
	if err := writeJSON(filepath.Join(outputDir, "manifest.json"), map[string]any{
		"run_id": report.RunID, "scope": report.Scope, "profile": profile, "environment": report.Environment,
		"started_at": report.StartedAt, "model_calls": 0, "credentials": "none; synthetic bearer token only",
	}); err != nil {
		return Report{}, err
	}
	e, err := openEvidence(outputDir)
	if err != nil {
		return Report{}, err
	}
	closed := false
	defer func() {
		if !closed {
			_ = e.Close()
		}
	}()

	for _, clients := range profile.BaselineClients {
		phase, runErr := runBaseline(ctx, e, profile.BaselineJobs, clients)
		report.Phases = append(report.Phases, phase)
		if runErr != nil {
			report.FinishedAt = time.Now().UTC()
			report.DurationMS = report.FinishedAt.Sub(started).Milliseconds()
			_ = writeJSON(filepath.Join(outputDir, "report.json"), report)
			return report, runErr
		}
	}
	phaseRunners := []func(context.Context, *evidence, Profile) (PhaseResult, error){
		runOverload,
		runIdempotency,
		runEventsAndSSE,
		runCancellation,
		runRestart,
		runSoak,
	}
	for _, runner := range phaseRunners {
		phase, runErr := runner(ctx, e, profile)
		report.Phases = append(report.Phases, phase)
		if runErr != nil {
			report.FinishedAt = time.Now().UTC()
			report.DurationMS = report.FinishedAt.Sub(started).Milliseconds()
			_ = writeJSON(filepath.Join(outputDir, "report.json"), report)
			return report, runErr
		}
	}
	report.Passed = true
	for _, phase := range report.Phases {
		if !phase.Passed {
			report.Passed = false
			break
		}
	}
	report.CertificateEligible = report.Passed && profile.Name == "certificate-a" && len(report.UnmetExternalGates) == 0
	report.FinishedAt = time.Now().UTC()
	report.DurationMS = report.FinishedAt.Sub(started).Milliseconds()
	if err := writeJSON(filepath.Join(outputDir, "report.json"), report); err != nil {
		return report, err
	}
	if err := e.Close(); err != nil {
		return report, err
	}
	closed = true
	if err := writeMetrics(filepath.Join(outputDir, "metrics.prom"), report); err != nil {
		return report, err
	}
	if err := writeChecksums(outputDir); err != nil {
		return report, err
	}
	return report, nil
}

func runBaseline(ctx context.Context, e *evidence, jobs, clients int) (PhaseResult, error) {
	name := "baseline-c" + strconv.Itoa(clients)
	phase := newPhase(name)
	root, err := os.MkdirTemp("", "codexexec-reliability-baseline-")
	if err != nil {
		return phase, err
	}
	defer os.RemoveAll(root)
	runner := &fakeRunner{}
	env, err := newTestEnvironment(ctx, root, 4, jobs+clients, 2, runner)
	if err != nil {
		return phase, err
	}
	defer env.Close()
	phase.ResourceStart = captureResource(name + "-start")
	e.resource(phase.ResourceStart)
	requests := makeRequests(name, jobs)
	outcomes := submitConcurrent(ctx, e, name, env, requests, clients)
	phase.Attempted = len(outcomes)
	ids, latencies := collectSubmissions(&phase, outcomes, map[int]bool{http.StatusAccepted: true})
	phase.SubmitLatency = summarize(latencies)
	phase.UniqueJobs = len(uniqueStrings(ids))
	if phase.Accepted != jobs {
		phase.fail("accepted %d of %d baseline jobs", phase.Accepted, jobs)
	}
	if phase.UniqueJobs != phase.Accepted {
		phase.fail("%d accepted submissions produced %d unique job IDs", phase.Accepted, phase.UniqueJobs)
	}
	if !waitForTerminal(ctx, env.manager, phase.Accepted, 10*time.Minute) {
		phase.fail("jobs did not drain before the deadline")
	}
	auditJobs(e, name, env.manager, ids, map[domain.Status]bool{domain.StatusSucceeded: true}, &phase)
	if phase.SubmitLatency.P95MS > 250 {
		phase.fail("submit p95 %.3f ms exceeds 250 ms gate", phase.SubmitLatency.P95MS)
	}
	if phase.SubmitLatency.P99MS > 1000 {
		phase.fail("submit p99 %.3f ms exceeds 1000 ms gate", phase.SubmitLatency.P99MS)
	}
	phase.RunnerInvocations = runner.invocations.Load()
	if int(phase.RunnerInvocations) != phase.Accepted {
		phase.fail("runner invocations %d do not match accepted jobs %d", phase.RunnerInvocations, phase.Accepted)
	}
	auditDataDir(root, &phase)
	settleResources(env)
	phase.ResourceEnd = captureResource(name + "-end")
	e.resource(phase.ResourceEnd)
	phase.finish()
	return phase, nil
}

func runOverload(ctx context.Context, e *evidence, profile Profile) (PhaseResult, error) {
	name := "overload"
	phase := newPhase(name)
	root, err := os.MkdirTemp("", "codexexec-reliability-overload-")
	if err != nil {
		return phase, err
	}
	defer os.RemoveAll(root)
	gate := make(chan struct{})
	runner := &fakeRunner{gate: gate, delay: 10 * time.Millisecond}
	env, err := newTestEnvironment(ctx, root, profile.OverloadWorkers, profile.OverloadQueue, 2, runner)
	if err != nil {
		return phase, err
	}
	defer env.Close()
	phase.ResourceStart = captureResource(name + "-start")
	e.resource(phase.ResourceStart)
	warm := makeRequests(name+"-warm", profile.OverloadWorkers)
	warmOutcomes := submitConcurrent(ctx, e, name, env, warm, 1)
	if !waitForActive(ctx, runner, int64(profile.OverloadWorkers), 10*time.Second) {
		close(gate)
		return phase, errors.New("overload workers did not become active")
	}
	requests := makeRequests(name, profile.OverloadAttempts-profile.OverloadWorkers)
	burst := submitConcurrent(ctx, e, name, env, requests, profile.OverloadClients)
	outcomes := append(warmOutcomes, burst...)
	phase.Attempted = len(outcomes)
	ids, latencies := collectSubmissions(&phase, outcomes, map[int]bool{http.StatusAccepted: true, http.StatusTooManyRequests: true})
	phase.SubmitLatency = summarize(latencies)
	phase.UniqueJobs = len(uniqueStrings(ids))
	expectedAccepted := profile.OverloadWorkers + profile.OverloadQueue
	if phase.Accepted != expectedAccepted {
		phase.fail("accepted %d jobs at a deterministic full queue; expected %d", phase.Accepted, expectedAccepted)
	}
	if phase.Rejected != profile.OverloadAttempts-expectedAccepted {
		phase.fail("rejected %d overload attempts; expected %d", phase.Rejected, profile.OverloadAttempts-expectedAccepted)
	}
	close(gate)
	if !waitForTerminal(ctx, env.manager, phase.Accepted, 10*time.Minute) {
		phase.fail("accepted overload jobs did not drain")
	}
	auditJobs(e, name, env.manager, ids, map[domain.Status]bool{domain.StatusSucceeded: true}, &phase)
	phase.RunnerInvocations = runner.invocations.Load()
	if int(phase.RunnerInvocations) != phase.Accepted {
		phase.fail("rejected work reached the runner: invocations=%d accepted=%d", phase.RunnerInvocations, phase.Accepted)
	}
	auditDataDir(root, &phase)
	settleResources(env)
	phase.ResourceEnd = captureResource(name + "-end")
	e.resource(phase.ResourceEnd)
	phase.finish()
	return phase, nil
}

func runIdempotency(ctx context.Context, e *evidence, profile Profile) (PhaseResult, error) {
	name := "idempotency-storm"
	phase := newPhase(name)
	root, err := os.MkdirTemp("", "codexexec-reliability-idempotency-")
	if err != nil {
		return phase, err
	}
	defer os.RemoveAll(root)
	runner := &fakeRunner{delay: 5 * time.Millisecond}
	env, err := newTestEnvironment(ctx, root, 2, 8, 2, runner)
	if err != nil {
		return phase, err
	}
	defer env.Close()
	phase.ResourceStart = captureResource(name + "-start")
	e.resource(phase.ResourceStart)
	requests := make([]domain.SubmitRequest, profile.IdempotencyAttempts)
	for index := range requests {
		requests[index] = domain.SubmitRequest{Prompt: "identical request", Sandbox: "workspace-write", IdempotencyKey: "idem-storm"}
	}
	outcomes := submitConcurrent(ctx, e, name, env, requests, min(profile.IdempotencyAttempts, 256))
	phase.Attempted = len(outcomes)
	ids, latencies := collectSubmissions(&phase, outcomes, map[int]bool{http.StatusAccepted: true, http.StatusOK: true})
	phase.SubmitLatency = summarize(latencies)
	phase.UniqueJobs = len(uniqueStrings(ids))
	created := 0
	for _, outcome := range outcomes {
		if outcome.status == http.StatusAccepted {
			created++
		}
	}
	if created != 1 || phase.UniqueJobs != 1 {
		phase.fail("idempotency storm created=%d unique_jobs=%d; expected one", created, phase.UniqueJobs)
	}
	conflict := domain.SubmitRequest{Prompt: "different request", Sandbox: "workspace-write", IdempotencyKey: "idem-storm"}
	conflictOutcome := submitOne(ctx, env, conflict)
	e.submission(name, profile.IdempotencyAttempts, conflictOutcome.status, conflictOutcome.job.ID, conflictOutcome.latency, errorText(conflictOutcome.err))
	if conflictOutcome.status != http.StatusConflict {
		phase.fail("idempotency hash conflict returned HTTP %d instead of 409", conflictOutcome.status)
	}
	if !waitForTerminal(ctx, env.manager, 1, time.Minute) {
		phase.fail("idempotent job did not reach terminal state")
	}
	auditJobs(e, name, env.manager, ids[:min(len(ids), 1)], map[domain.Status]bool{domain.StatusSucceeded: true}, &phase)
	phase.RunnerInvocations = runner.invocations.Load()
	if phase.RunnerInvocations != 1 {
		phase.fail("idempotency storm invoked the runner %d times", phase.RunnerInvocations)
	}
	settleResources(env)
	phase.ResourceEnd = captureResource(name + "-end")
	e.resource(phase.ResourceEnd)
	phase.finish()
	return phase, nil
}

func runEventsAndSSE(ctx context.Context, e *evidence, profile Profile) (PhaseResult, error) {
	name := "events-and-sse"
	phase := newPhase(name)
	root, err := os.MkdirTemp("", "codexexec-reliability-events-")
	if err != nil {
		return phase, err
	}
	defer os.RemoveAll(root)
	runner := &fakeRunner{events: profile.EventsPerJob}
	env, err := newTestEnvironment(ctx, root, 4, profile.EventJobs+64, profile.EventsPerJob+2, runner)
	if err != nil {
		return phase, err
	}
	defer env.Close()
	phase.ResourceStart = captureResource(name + "-start")
	e.resource(phase.ResourceStart)
	requests := makeRequests(name, profile.EventJobs)
	outcomes := submitConcurrent(ctx, e, name, env, requests, 64)
	phase.Attempted = len(outcomes)
	ids, latencies := collectSubmissions(&phase, outcomes, map[int]bool{http.StatusAccepted: true})
	phase.SubmitLatency = summarize(latencies)
	phase.UniqueJobs = len(uniqueStrings(ids))
	if !waitForTerminal(ctx, env.manager, phase.Accepted, 20*time.Minute) {
		phase.fail("event-heavy jobs did not drain")
	}
	auditJobs(e, name, env.manager, ids, map[domain.Status]bool{domain.StatusSucceeded: true}, &phase)
	for cycle := 0; cycle < profile.SSEReconnects && len(ids) > 0; cycle++ {
		jobID := ids[cycle%len(ids)]
		job, getErr := env.manager.Get(jobID)
		if getErr != nil {
			phase.fail("SSE cycle %d get job: %v", cycle, getErr)
			continue
		}
		after := uint64((cycle * 17) % int(job.EventCount+1))
		sequences, streamErr := readSSE(ctx, env, jobID, after)
		if streamErr != nil {
			phase.fail("SSE cycle %d: %v", cycle, streamErr)
			continue
		}
		expected := int(job.EventCount - after)
		if len(sequences) != expected {
			phase.fail("SSE cycle %d after=%d returned %d events; expected %d", cycle, after, len(sequences), expected)
			continue
		}
		for index, sequence := range sequences {
			if sequence != after+uint64(index)+1 {
				phase.fail("SSE cycle %d sequence gap at %d", cycle, sequence)
				break
			}
		}
	}
	phase.RunnerInvocations = runner.invocations.Load()
	settleResources(env)
	phase.ResourceEnd = captureResource(name + "-end")
	e.resource(phase.ResourceEnd)
	phase.finish()
	return phase, nil
}

func runCancellation(ctx context.Context, e *evidence, profile Profile) (PhaseResult, error) {
	name := "cancellation-race"
	phase := newPhase(name)
	root, err := os.MkdirTemp("", "codexexec-reliability-cancel-")
	if err != nil {
		return phase, err
	}
	defer os.RemoveAll(root)
	runner := &fakeRunner{delay: 20 * time.Millisecond, events: 2}
	env, err := newTestEnvironment(ctx, root, 8, profile.CancelJobs+64, 8, runner)
	if err != nil {
		return phase, err
	}
	defer env.Close()
	phase.ResourceStart = captureResource(name + "-start")
	e.resource(phase.ResourceStart)
	outcomes := submitConcurrent(ctx, e, name, env, makeRequests(name, profile.CancelJobs), 128)
	phase.Attempted = len(outcomes)
	ids, submitLatencies := collectSubmissions(&phase, outcomes, map[int]bool{http.StatusAccepted: true})
	phase.SubmitLatency = summarize(submitLatencies)
	phase.UniqueJobs = len(uniqueStrings(ids))
	actionLatencies := cancelConcurrent(ctx, e, name, env, ids, 128, &phase)
	phase.ActionLatency = summarize(actionLatencies)
	if !waitForTerminal(ctx, env.manager, phase.Accepted, 5*time.Minute) {
		phase.fail("canceled jobs did not reach terminal state")
	}
	auditJobs(e, name, env.manager, ids, map[domain.Status]bool{domain.StatusSucceeded: true, domain.StatusCanceled: true}, &phase)
	if phase.ActionLatency.P95MS > 2000 {
		phase.fail("cancellation p95 %.3f ms exceeds 2000 ms gate", phase.ActionLatency.P95MS)
	}
	phase.RunnerInvocations = runner.invocations.Load()
	if runner.active.Load() != 0 {
		phase.fail("%d fake runner processes remained active", runner.active.Load())
	}
	settleResources(env)
	phase.ResourceEnd = captureResource(name + "-end")
	e.resource(phase.ResourceEnd)
	phase.finish()
	return phase, nil
}

func runRestart(ctx context.Context, e *evidence, profile Profile) (PhaseResult, error) {
	name := "clean-restart-recovery"
	phase := newPhase(name)
	root, err := os.MkdirTemp("", "codexexec-reliability-restart-")
	if err != nil {
		return phase, err
	}
	defer os.RemoveAll(root)
	gate := make(chan struct{})
	firstRunner := &fakeRunner{gate: gate}
	first, err := newTestEnvironment(ctx, root, 4, profile.RestartJobs+16, 4, firstRunner)
	if err != nil {
		return phase, err
	}
	phase.ResourceStart = captureResource(name + "-start")
	e.resource(phase.ResourceStart)
	requests := makeRequests(name, profile.RestartJobs)
	outcomes := submitConcurrent(ctx, e, name, first, requests, 64)
	phase.Attempted = len(outcomes)
	ids, latencies := collectSubmissions(&phase, outcomes, map[int]bool{http.StatusAccepted: true})
	phase.SubmitLatency = summarize(latencies)
	phase.UniqueJobs = len(uniqueStrings(ids))
	if !waitForActive(ctx, firstRunner, 4, 10*time.Second) {
		first.Close()
		return phase, errors.New("restart test never reached four running jobs")
	}
	faultAt := time.Now()
	e.fault("%s clean stop injected with %d accepted jobs and %d active runners", faultAt.UTC().Format(time.RFC3339Nano), phase.Accepted, firstRunner.active.Load())
	first.Close()
	secondRunner := &fakeRunner{events: 1}
	second, err := newTestEnvironment(ctx, root, 4, profile.RestartJobs+16, 4, secondRunner)
	if err != nil {
		return phase, fmt.Errorf("restart gateway: %w", err)
	}
	defer second.Close()
	if !waitForTerminal(ctx, second.manager, phase.Accepted, 10*time.Minute) {
		phase.fail("recovered jobs did not drain")
	}
	phase.RecoveryMS = time.Since(faultAt).Milliseconds()
	if phase.RecoveryMS > 30_000 {
		phase.fail("recovery took %d ms; gate is 30000 ms", phase.RecoveryMS)
	}
	auditJobs(e, name, second.manager, ids, map[domain.Status]bool{domain.StatusSucceeded: true}, &phase)
	if len(requests) > 0 && len(ids) > 0 {
		outcome := submitOne(ctx, second, requests[0])
		e.submission(name, profile.RestartJobs, outcome.status, outcome.job.ID, outcome.latency, errorText(outcome.err))
		if outcome.status != http.StatusOK || outcome.job.ID != ids[0] {
			phase.fail("idempotency mapping did not survive restart")
		}
	}
	phase.RunnerInvocations = firstRunner.invocations.Load() + secondRunner.invocations.Load()
	if phase.RunnerInvocations < uint64(phase.Accepted) || phase.RunnerInvocations > uint64(phase.Accepted*2) {
		phase.fail("restart attempts %d fall outside at-least-once bound [%d,%d]", phase.RunnerInvocations, phase.Accepted, phase.Accepted*2)
	}
	auditDataDir(root, &phase)
	settleResources(second)
	phase.ResourceEnd = captureResource(name + "-end")
	e.resource(phase.ResourceEnd)
	phase.finish()
	return phase, nil
}

func runSoak(ctx context.Context, e *evidence, profile Profile) (PhaseResult, error) {
	name := "bounded-soak"
	phase := newPhase(name)
	root, err := os.MkdirTemp("", "codexexec-reliability-soak-")
	if err != nil {
		return phase, err
	}
	defer os.RemoveAll(root)
	runner := &fakeRunner{delay: 2 * time.Millisecond, events: 2}
	env, err := newTestEnvironment(ctx, root, 4, profile.SoakBatch+64, 8, runner)
	if err != nil {
		return phase, err
	}
	defer env.Close()
	runtime.GC()
	phase.ResourceStart = captureResource(name + "-start")
	e.resource(phase.ResourceStart)
	deadline := time.Now().Add(profile.SoakDuration)
	allIDs := make([]string, 0)
	allLatencies := make([]time.Duration, 0)
	batch := 0
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return phase, ctx.Err()
		default:
		}
		requests := makeRequests(fmt.Sprintf("%s-%d", name, batch), profile.SoakBatch)
		outcomes := submitConcurrent(ctx, e, name, env, requests, 32)
		phase.Attempted += len(outcomes)
		ids, latencies := collectSubmissions(&phase, outcomes, map[int]bool{http.StatusAccepted: true})
		allIDs = append(allIDs, ids...)
		allLatencies = append(allLatencies, latencies...)
		if !waitForTerminal(ctx, env.manager, phase.Accepted, 2*time.Minute) {
			phase.fail("soak batch %d did not drain", batch)
			break
		}
		if batch%10 == 0 {
			sample := captureResource(name + "-sample")
			e.resource(sample)
		}
		batch++
	}
	phase.SubmitLatency = summarize(allLatencies)
	phase.UniqueJobs = len(uniqueStrings(allIDs))
	auditJobs(e, name, env.manager, allIDs, map[domain.Status]bool{domain.StatusSucceeded: true}, &phase)
	phase.RunnerInvocations = runner.invocations.Load()
	if int(phase.RunnerInvocations) != phase.Accepted {
		phase.fail("soak runner invocations %d do not match accepted jobs %d", phase.RunnerInvocations, phase.Accepted)
	}
	settleResources(env)
	phase.ResourceEnd = captureResource(name + "-end")
	e.resource(phase.ResourceEnd)
	if profile.SoakDuration >= 2*time.Hour {
		hours := profile.SoakDuration.Hours()
		growthPerHour := float64(int64(phase.ResourceEnd.HeapAllocBytes)-int64(phase.ResourceStart.HeapAllocBytes)) / hours
		if growthPerHour > 50*1024*1024 {
			phase.fail("heap growth %.0f bytes/hour exceeds 50 MiB/hour", growthPerHour)
		}
	}
	auditDataDir(root, &phase)
	phase.finish()
	return phase, nil
}

func makeRequests(prefix string, count int) []domain.SubmitRequest {
	requests := make([]domain.SubmitRequest, count)
	for index := range requests {
		requests[index] = domain.SubmitRequest{
			Prompt:         fmt.Sprintf("reliability validation %s %d", prefix, index),
			Sandbox:        "workspace-write",
			IdempotencyKey: fmt.Sprintf("%s-%d", prefix, index),
		}
	}
	return requests
}

func submitConcurrent(ctx context.Context, e *evidence, phase string, env *testEnvironment, requests []domain.SubmitRequest, clients int) []submitOutcome {
	outcomes := make([]submitOutcome, len(requests))
	indices := make(chan int)
	var group sync.WaitGroup
	workers := min(max(clients, 1), max(len(requests), 1))
	for worker := 0; worker < workers; worker++ {
		group.Add(1)
		go func() {
			defer group.Done()
			for index := range indices {
				outcome := submitOne(ctx, env, requests[index])
				outcomes[index] = outcome
				e.submission(phase, index, outcome.status, outcome.job.ID, outcome.latency, errorText(outcome.err))
			}
		}()
	}
	for index := range requests {
		select {
		case <-ctx.Done():
			close(indices)
			group.Wait()
			return outcomes
		case indices <- index:
		}
	}
	close(indices)
	group.Wait()
	return outcomes
}

func submitOne(ctx context.Context, env *testEnvironment, request domain.SubmitRequest) submitOutcome {
	body, err := json.Marshal(request)
	if err != nil {
		return submitOutcome{err: err}
	}
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, env.server.URL+"/v1/jobs", bytes.NewReader(body))
	if err != nil {
		return submitOutcome{err: err}
	}
	httpRequest.Header.Set("Content-Type", "application/json")
	httpRequest.Header.Set("Authorization", "Bearer "+syntheticGatewayToken)
	started := time.Now()
	response, err := env.client.Do(httpRequest)
	latency := time.Since(started)
	if err != nil {
		return submitOutcome{latency: latency, err: err}
	}
	defer response.Body.Close()
	outcome := submitOutcome{status: response.StatusCode, latency: latency}
	if response.StatusCode == http.StatusAccepted || response.StatusCode == http.StatusOK {
		if err := json.NewDecoder(response.Body).Decode(&outcome.job); err != nil {
			outcome.err = err
		}
	} else {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
	}
	return outcome
}

func cancelConcurrent(ctx context.Context, e *evidence, phase string, env *testEnvironment, ids []string, clients int, result *PhaseResult) []time.Duration {
	latencies := make([]time.Duration, len(ids))
	indices := make(chan int)
	var group sync.WaitGroup
	var failureMu sync.Mutex
	for worker := 0; worker < min(clients, max(len(ids), 1)); worker++ {
		group.Add(1)
		go func() {
			defer group.Done()
			for index := range indices {
				request, err := http.NewRequestWithContext(ctx, http.MethodDelete, env.server.URL+"/v1/jobs/"+ids[index], nil)
				if err != nil {
					failureMu.Lock()
					result.fail("construct cancel request: %v", err)
					failureMu.Unlock()
					continue
				}
				request.Header.Set("Authorization", "Bearer "+syntheticGatewayToken)
				started := time.Now()
				response, err := env.client.Do(request)
				latencies[index] = time.Since(started)
				status := 0
				if response != nil {
					status = response.StatusCode
					_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
					_ = response.Body.Close()
				}
				e.actionLatency(phase, "cancel", status, latencies[index])
				if err != nil || status != http.StatusAccepted && status != http.StatusOK {
					failureMu.Lock()
					result.fail("cancel job %s returned HTTP %d: %v", ids[index], status, err)
					failureMu.Unlock()
				}
			}
		}()
	}
	for index := range ids {
		indices <- index
	}
	close(indices)
	group.Wait()
	return latencies
}

func collectSubmissions(phase *PhaseResult, outcomes []submitOutcome, allowed map[int]bool) ([]string, []time.Duration) {
	ids := make([]string, 0, len(outcomes))
	latencies := make([]time.Duration, 0, len(outcomes))
	for _, outcome := range outcomes {
		latencies = append(latencies, outcome.latency)
		if outcome.err != nil {
			phase.fail("submission transport/decode error: %v", outcome.err)
			continue
		}
		if !allowed[outcome.status] {
			phase.fail("unexpected submission HTTP status %d", outcome.status)
		}
		switch outcome.status {
		case http.StatusAccepted:
			phase.Accepted++
			ids = append(ids, outcome.job.ID)
		case http.StatusOK:
			ids = append(ids, outcome.job.ID)
		case http.StatusTooManyRequests:
			phase.Rejected++
		}
	}
	return ids, latencies
}

func auditJobs(e *evidence, phaseName string, manager *service.Manager, ids []string, allowed map[domain.Status]bool, phase *PhaseResult) {
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if _, exists := seen[id]; exists {
			continue
		}
		seen[id] = struct{}{}
		job, err := manager.Get(id)
		if err != nil {
			phase.fail("accepted job %s is missing: %v", id, err)
			continue
		}
		e.job(phaseName, job)
		switch job.Status {
		case domain.StatusSucceeded:
			phase.Succeeded++
		case domain.StatusFailed:
			phase.Failed++
		case domain.StatusCanceled:
			phase.Canceled++
		}
		if !allowed[job.Status] {
			phase.fail("job %s ended in disallowed status %s", id, job.Status)
		}
		events, err := manager.EventsAfter(id, 0)
		if err != nil {
			phase.fail("read events for %s: %v", id, err)
			continue
		}
		contiguous := uint64(len(events)) == job.EventCount
		terminal := 0
		for index, event := range events {
			if event.Seq != uint64(index+1) || event.JobID != id {
				contiguous = false
			}
			if event.Type == "terminal" {
				terminal++
				if index != len(events)-1 {
					contiguous = false
				}
			}
		}
		e.eventAudit(phaseName, id, uint64(len(events)), terminal, contiguous)
		phase.EventsAudited += uint64(len(events))
		if !contiguous {
			phase.fail("event sequence for %s is not an exact contiguous prefix", id)
		}
		if terminal != 1 {
			phase.fail("job %s has %d terminal events", id, terminal)
		}
	}
}

func readSSE(ctx context.Context, env *testEnvironment, jobID string, after uint64) ([]uint64, error) {
	url := fmt.Sprintf("%s/v1/jobs/%s/events?after=%d", env.server.URL, jobID, after)
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Authorization", "Bearer "+syntheticGatewayToken)
	response, err := env.client.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", response.StatusCode)
	}
	sequences := make([]uint64, 0)
	scanner := bufio.NewScanner(response.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var event domain.Event
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &event); err != nil {
			return nil, err
		}
		sequences = append(sequences, event.Seq)
	}
	return sequences, scanner.Err()
}

func waitForTerminal(ctx context.Context, manager *service.Manager, target int, timeout time.Duration) bool {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		counters := manager.Counters()
		if int(counters.Succeeded+counters.Failed+counters.Canceled) >= target {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-deadline.C:
			return false
		case <-ticker.C:
		}
	}
}

func waitForActive(ctx context.Context, runner *fakeRunner, target int64, timeout time.Duration) bool {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		if runner.active.Load() >= target {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-deadline.C:
			return false
		case <-ticker.C:
		}
	}
}

func auditDataDir(root string, phase *PhaseResult) {
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("symlink found: %s", path)
		}
		if strings.HasPrefix(entry.Name(), ".job-") {
			return fmt.Errorf("abandoned temporary job file: %s", path)
		}
		return nil
	})
	if err != nil {
		phase.fail("data directory audit: %v", err)
	}
}

func captureResource(phase string) ResourceSample {
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	return ResourceSample{
		At:             time.Now().UTC(),
		Phase:          phase,
		HeapAllocBytes: memory.HeapAlloc,
		HeapInuseBytes: memory.HeapInuse,
		Goroutines:     runtime.NumGoroutine(),
		OpenFiles:      openFileCount(),
	}
}

func settleResources(environment *testEnvironment) {
	environment.client.CloseIdleConnections()
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
}

func openFileCount() int {
	for _, directory := range []string{"/proc/self/fd", "/dev/fd"} {
		entries, err := os.ReadDir(directory)
		if err == nil {
			return len(entries)
		}
	}
	return -1
}

func newPhase(name string) PhaseResult {
	return PhaseResult{Name: name, StartedAt: time.Now().UTC(), Passed: true}
}

func (p *PhaseResult) fail(format string, args ...any) {
	p.Passed = false
	if len(p.Failures) < 50 {
		p.Failures = append(p.Failures, fmt.Sprintf(format, args...))
	}
}

func (p *PhaseResult) finish() {
	p.DurationMS = time.Since(p.StartedAt).Milliseconds()
}

func summarize(samples []time.Duration) Latency {
	if len(samples) == 0 {
		return Latency{}
	}
	values := append([]time.Duration(nil), samples...)
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	return Latency{
		Samples: len(values),
		P50MS:   durationMS(percentile(values, 0.50)),
		P95MS:   durationMS(percentile(values, 0.95)),
		P99MS:   durationMS(percentile(values, 0.99)),
		MaxMS:   durationMS(values[len(values)-1]),
	}
}

func percentile(values []time.Duration, fraction float64) time.Duration {
	index := int(float64(len(values)-1)*fraction + 0.5)
	return values[index]
}

func durationMS(duration time.Duration) float64 {
	return float64(duration.Microseconds()) / 1000
}

func uniqueStrings(values []string) map[string]struct{} {
	result := make(map[string]struct{}, len(values))
	for _, value := range values {
		if value != "" {
			result[value] = struct{}{}
		}
	}
	return result
}

func validateProfile(profile Profile) error {
	if profile.Name == "" || profile.BaselineJobs < 1 || len(profile.BaselineClients) == 0 || profile.OverloadAttempts <= profile.OverloadWorkers+profile.OverloadQueue ||
		profile.OverloadWorkers < 1 || profile.OverloadQueue < 1 || profile.EventJobs < 1 || profile.EventsPerJob < 1 || profile.SSEReconnects < 1 ||
		profile.IdempotencyAttempts < 2 || profile.CancelJobs < 1 || profile.RestartJobs < 4 || profile.SoakDuration <= 0 || profile.SoakBatch < 1 {
		return errors.New("invalid reliability profile")
	}
	return nil
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func writeJSON(path string, value any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o600)
}

func writeMetrics(path string, report Report) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	passed := 0
	if report.Passed {
		passed = 1
	}
	if _, err := fmt.Fprintf(file, "codexexec_reliability_run_passed %d\n", passed); err != nil {
		return err
	}
	for _, phase := range report.Phases {
		phasePassed := 0
		if phase.Passed {
			phasePassed = 1
		}
		name := strings.NewReplacer("-", "_", " ", "_").Replace(phase.Name)
		if _, err := fmt.Fprintf(file, "codexexec_reliability_phase_passed{phase=%q} %d\n", name, phasePassed); err != nil {
			return err
		}
	}
	return nil
}

func writeChecksums(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	lines := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || entry.Name() == "checksums.sha256" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return err
		}
		hash := sha256.Sum256(data)
		lines = append(lines, hex.EncodeToString(hash[:])+"  "+entry.Name())
	}
	sort.Strings(lines)
	return os.WriteFile(filepath.Join(dir, "checksums.sha256"), []byte(strings.Join(lines, "\n")+"\n"), 0o600)
}
