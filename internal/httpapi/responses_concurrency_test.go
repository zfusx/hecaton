package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
	"testing"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
	directresponses "github.com/zfusx/hecaton/internal/responses"
	"github.com/zfusx/hecaton/internal/service"
	"github.com/zfusx/hecaton/internal/store"
)

func TestResponsesHybridPublicHandlerAdmitsTwoHundredMixedClientsWithoutQueueing(t *testing.T) {
	runResponsesHybridPublicHandlerCertificate(t, 200)
}

func TestResponsesHybridPublicHandlerAdmitsOneHundredMixedClientsWithoutQueueing(t *testing.T) {
	runResponsesHybridPublicHandlerCertificate(t, 100)
}

func runResponsesHybridPublicHandlerCertificate(t *testing.T, clients int) {
	if clients < 2 || clients%2 != 0 {
		t.Fatalf("certificate clients = %d, want a positive even value", clients)
	}
	streamClients := clients / 2

	upstream := newPublicHoldingUpstream(clients)
	manager, api, runner, dataDir := newResponsesCertificateAPI(t, upstream)
	server := httptest.NewServer(api.Handler())
	defer server.Close()
	defer upstream.releaseAll()

	transport := &http.Transport{
		MaxIdleConns:        clients + 1,
		MaxIdleConnsPerHost: clients + 1,
		MaxConnsPerHost:     clients + 1,
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}
	assertPublicCertificateReadiness(t, client, server.URL, "before")
	containerCertificate := publicContainerCertificateConfigFromEnvironment(t)
	runtime.GC()
	baseline, err := samplePublicResources()
	if err != nil {
		t.Fatal(err)
	}

	type result struct {
		stream      bool
		status      int
		lane        string
		contentType string
		body        string
		err         error
	}
	results := make(chan result, clients)
	start := make(chan struct{})
	var ready sync.WaitGroup
	ready.Add(clients)
	for index := 0; index < clients; index++ {
		stream := index < streamClients
		go func() {
			ready.Done()
			<-start
			body := `{"model":"fake-model","input":"public JSON"}`
			if stream {
				body = `{"model":"fake-model","input":"public SSE","stream":true}`
			}
			request, err := http.NewRequest(http.MethodPost, server.URL+"/v1/responses", strings.NewReader(body))
			if err != nil {
				results <- result{stream: stream, err: err}
				return
			}
			request.Header.Set("Authorization", "Bearer test-token")
			request.Header.Set("Content-Type", "application/json")
			response, err := client.Do(request)
			if err != nil {
				results <- result{stream: stream, err: err}
				return
			}
			responseBody, readErr := io.ReadAll(response.Body)
			closeErr := response.Body.Close()
			results <- result{
				stream:      stream,
				status:      response.StatusCode,
				lane:        response.Header.Get(responsesLaneHeader),
				contentType: response.Header.Get("Content-Type"),
				body:        string(responseBody),
				err:         errors.Join(readErr, closeErr),
			}
		}()
	}
	ready.Wait()
	started := time.Now()
	close(start)

	latencies := make([]time.Duration, 0, clients)
	streamArrivals := 0
	arrivalDeadline := time.NewTimer(5 * time.Second)
	defer arrivalDeadline.Stop()
	for len(latencies) < clients {
		select {
		case arrival := <-upstream.arrivals:
			latencies = append(latencies, arrival.at.Sub(started))
			if arrival.stream {
				streamArrivals++
			}
		case <-arrivalDeadline.C:
			t.Fatalf("only %d/%d public requests reached the holding upstream", len(latencies), clients)
		}
	}

	overloadRequest, err := http.NewRequest(http.MethodPost, server.URL+"/v1/responses",
		strings.NewReader(`{"model":"fake-model","input":"request 201"}`))
	if err != nil {
		t.Fatal(err)
	}
	overloadRequest.Header.Set("Authorization", "Bearer test-token")
	overloadRequest.Header.Set("Content-Type", "application/json")
	overloadContext, cancelOverload := context.WithTimeout(overloadRequest.Context(), time.Second)
	defer cancelOverload()
	overloadStarted := time.Now()
	overloadResponse, err := client.Do(overloadRequest.WithContext(overloadContext))
	overloadLatency := time.Since(overloadStarted)
	if err != nil {
		t.Fatalf("request 201 failed before receiving the overload response: %v", err)
	}
	overloadBody, err := io.ReadAll(overloadResponse.Body)
	if closeErr := overloadResponse.Body.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		t.Fatal(err)
	}
	var overloadError responsesError
	if err := json.Unmarshal(overloadBody, &overloadError); err != nil {
		t.Fatalf("decode request 201 response: %v; body = %s", err, overloadBody)
	}
	if overloadResponse.StatusCode != http.StatusTooManyRequests ||
		overloadResponse.Header.Get(responsesLaneHeader) != responsesLaneDirect ||
		overloadError.Error.Code != "fast_lane_full" {
		t.Fatalf("request 201 = status %d, lane %q, error %#v",
			overloadResponse.StatusCode, overloadResponse.Header.Get(responsesLaneHeader), overloadError)
	}
	if overloadLatency > 250*time.Millisecond {
		t.Fatalf("request 201 overload response took %s, want <= 250ms", overloadLatency)
	}
	if calls := upstream.calls.Load(); calls != int64(clients) {
		t.Fatalf("holding upstream accepted %d calls before release, want %d", calls, clients)
	}
	peak, err := samplePublicResources()
	if err != nil {
		t.Fatal(err)
	}
	assertPublicPeakResources(t, baseline, peak, clients)
	var containerPeak containerCertificateSnapshot
	if containerCertificate.enabled {
		containerPeak, err = sampleContainerCertificate()
		if err != nil {
			t.Fatal(err)
		}
		assertContainerCertificate(t, containerPeak)
		if containerCertificate.hold > 0 {
			time.Sleep(containerCertificate.hold)
		}
	}

	sort.Slice(latencies, func(left, right int) bool { return latencies[left] < latencies[right] })
	p95 := latencies[(len(latencies)*95+99)/100-1]
	maximum := latencies[len(latencies)-1]
	if p95 > 250*time.Millisecond || maximum > time.Second {
		t.Fatalf("public arrival latency p95 = %s, max = %s", p95, maximum)
	}
	if streamArrivals != streamClients {
		t.Fatalf("stream arrivals = %d, want %d", streamArrivals, streamClients)
	}

	upstream.releaseAll()
	resultDeadline := time.NewTimer(10 * time.Second)
	defer resultDeadline.Stop()
	jsonResults := 0
	streamResults := 0
	for completed := 0; completed < clients; completed++ {
		select {
		case received := <-results:
			if received.err != nil {
				t.Fatalf("public client failed: %v", received.err)
			}
			if received.status != http.StatusOK || received.lane != responsesLaneDirect {
				t.Fatalf("public response = status %d, lane %q, body %s",
					received.status, received.lane, received.body)
			}
			if received.stream {
				streamResults++
				assertPublicCertificateStream(t, received.contentType, received.body)
				continue
			}
			jsonResults++
			if received.contentType != "application/json" ||
				received.body != `{"id":"resp_public","object":"response","status":"completed"}` {
				t.Fatalf("public JSON response = content-type %q, body %s", received.contentType, received.body)
			}
		case <-resultDeadline.C:
			t.Fatalf("only %d/%d public clients completed", completed, clients)
		}
	}

	if jsonResults != clients-streamClients || streamResults != streamClients ||
		upstream.jsonCalls.Load() != int64(clients-streamClients) || upstream.streamCalls.Load() != int64(streamClients) ||
		upstream.calls.Load() != int64(clients) {
		t.Fatalf("results JSON/SSE = %d/%d, upstream JSON/SSE/total = %d/%d/%d",
			jsonResults, streamResults, upstream.jsonCalls.Load(), upstream.streamCalls.Load(), upstream.calls.Load())
	}
	assertFastLaneUsedNoCodexOrWorkspace(t, manager, runner, dataDir)
	assertPublicCertificateReadiness(t, client, server.URL, "after")
	transport.CloseIdleConnections()
	drained, err := waitForPublicResourceDrain(baseline, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var containerDrain containerCertificateSnapshot
	if containerCertificate.enabled {
		containerDrain, err = sampleContainerCertificate()
		if err != nil {
			t.Fatal(err)
		}
		assertContainerCertificate(t, containerDrain)
	}
	t.Logf("public certificate: clients=%d JSON=%d SSE=%d p95_arrival=%s max_arrival=%s overload=%s manager_submitted=0",
		clients, jsonResults, streamResults, p95, maximum, overloadLatency)
	t.Logf("public resources baseline/peak/drain: fd=%d/%d/%d goroutines=%d/%d/%d heap_inuse_mib=%.2f/%.2f/%.2f",
		baseline.fileDescriptors, peak.fileDescriptors, drained.fileDescriptors,
		baseline.goroutines, peak.goroutines, drained.goroutines,
		bytesToMiB(baseline.heapInuse), bytesToMiB(peak.heapInuse), bytesToMiB(drained.heapInuse))
	t.Log("public readiness: before=ready after=ready")
	if containerCertificate.enabled {
		t.Logf("container certificate peak/drain: cpu_quota=%d/%d memory_limit=%d rss=%d/%d rss_hwm=%d/%d cgroup_current=%d/%d cgroup_peak=%d/%d cpu_usage_usec=%d/%d oom=%d/%d oom_kill=%d/%d",
			containerPeak.cpuQuotaMicros, containerPeak.cpuPeriodMicros, containerPeak.memoryLimit,
			containerPeak.processRSS, containerDrain.processRSS,
			containerPeak.processRSSHighWater, containerDrain.processRSSHighWater,
			containerPeak.memoryCurrent, containerDrain.memoryCurrent,
			containerPeak.memoryPeak, containerDrain.memoryPeak,
			containerPeak.cpuUsageMicros, containerDrain.cpuUsageMicros,
			containerPeak.oomEvents, containerDrain.oomEvents,
			containerPeak.oomKills, containerDrain.oomKills)
	}
}

func assertPublicCertificateReadiness(t *testing.T, client *http.Client, serverURL, phase string) {
	t.Helper()
	requestContext, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(requestContext, http.MethodGet, serverURL+"/readyz", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("%s readiness request: %v", phase, err)
	}
	body, readErr := io.ReadAll(io.LimitReader(response.Body, 1025))
	closeErr := response.Body.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		t.Fatalf("%s readiness response: %v", phase, err)
	}
	if response.StatusCode != http.StatusOK || len(body) > 1024 || string(body) != "{\"status\":\"ready\"}\n" {
		t.Fatalf("%s readiness = status %d, body %q", phase, response.StatusCode, body)
	}
}

func TestResponsesHybridClientCancellationReleasesSlotWithoutCodexOrWorkspace(t *testing.T) {
	upstream := newPublicHoldingUpstream(1)
	manager, api, runner, dataDir := newResponsesCertificateAPI(t, upstream)
	server := httptest.NewServer(api.Handler())
	defer server.Close()
	defer upstream.releaseAll()

	transport := &http.Transport{MaxConnsPerHost: 2, MaxIdleConnsPerHost: 2}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}

	requestContext, cancelRequest := context.WithCancel(context.Background())
	canceledRequest, err := http.NewRequestWithContext(requestContext, http.MethodPost,
		server.URL+"/v1/responses", strings.NewReader(`{"model":"fake-model","input":"cancel me","stream":true}`))
	if err != nil {
		t.Fatal(err)
	}
	canceledRequest.Header.Set("Authorization", "Bearer test-token")
	canceledRequest.Header.Set("Content-Type", "application/json")
	canceledResult := make(chan error, 1)
	go func() {
		response, requestErr := client.Do(canceledRequest)
		if response != nil {
			requestErr = errors.Join(requestErr, response.Body.Close())
		}
		canceledResult <- requestErr
	}()

	select {
	case arrival := <-upstream.arrivals:
		if !arrival.stream {
			t.Fatal("canceled public request did not select the streaming direct lane")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled public request did not reach the holding upstream")
	}
	cancelRequest()

	select {
	case <-upstream.cancellations:
	case <-time.After(2 * time.Second):
		t.Fatal("fake upstream did not observe the canceled client context")
	}
	select {
	case requestErr := <-canceledResult:
		if !errors.Is(requestErr, context.Canceled) {
			t.Fatalf("canceled client error = %v, want context cancellation", requestErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled public client did not return")
	}
	if occupied := len(upstream.slots); occupied != 0 {
		t.Fatalf("occupied direct slots after cancellation = %d, want 0", occupied)
	}

	recoveryResult := make(chan struct {
		status int
		lane   string
		body   string
		err    error
	}, 1)
	go func() {
		recoveryRequest, requestErr := http.NewRequest(http.MethodPost, server.URL+"/v1/responses",
			strings.NewReader(`{"model":"fake-model","input":"slot recovered"}`))
		if requestErr != nil {
			recoveryResult <- struct {
				status int
				lane   string
				body   string
				err    error
			}{err: requestErr}
			return
		}
		recoveryRequest.Header.Set("Authorization", "Bearer test-token")
		recoveryRequest.Header.Set("Content-Type", "application/json")
		response, requestErr := client.Do(recoveryRequest)
		if requestErr != nil {
			recoveryResult <- struct {
				status int
				lane   string
				body   string
				err    error
			}{err: requestErr}
			return
		}
		body, readErr := io.ReadAll(response.Body)
		closeErr := response.Body.Close()
		recoveryResult <- struct {
			status int
			lane   string
			body   string
			err    error
		}{
			status: response.StatusCode,
			lane:   response.Header.Get(responsesLaneHeader),
			body:   string(body),
			err:    errors.Join(readErr, closeErr),
		}
	}()

	select {
	case arrival := <-upstream.arrivals:
		if arrival.stream {
			t.Fatal("slot-recovery request unexpectedly selected streaming")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("replacement request did not reuse the canceled direct slot")
	}
	upstream.releaseAll()
	select {
	case result := <-recoveryResult:
		if result.err != nil || result.status != http.StatusOK || result.lane != responsesLaneDirect ||
			result.body != `{"id":"resp_public","object":"response","status":"completed"}` {
			t.Fatalf("slot-recovery response = status %d, lane %q, body %s, error %v",
				result.status, result.lane, result.body, result.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("replacement request did not complete after release")
	}

	if upstream.calls.Load() != 2 || upstream.streamCalls.Load() != 1 ||
		upstream.jsonCalls.Load() != 1 || upstream.canceledCalls.Load() != 1 {
		t.Fatalf("upstream calls JSON/SSE/canceled/total = %d/%d/%d/%d",
			upstream.jsonCalls.Load(), upstream.streamCalls.Load(), upstream.canceledCalls.Load(), upstream.calls.Load())
	}
	assertFastLaneUsedNoCodexOrWorkspace(t, manager, runner, dataDir)
}

func assertPublicCertificateStream(t *testing.T, contentType, body string) {
	t.Helper()
	if contentType != "text/event-stream" || strings.Count(body, "event: ") != 3 {
		t.Fatalf("public SSE response = content-type %q, body %s", contentType, body)
	}
	previous := -1
	for _, marker := range []string{
		"event: response.created\n",
		"event: response.output_text.delta\n",
		"event: response.completed\n",
	} {
		position := strings.Index(body, marker)
		if position <= previous {
			t.Fatalf("public SSE events are missing or out of order: %s", body)
		}
		previous = position
	}
}

type publicHoldingArrival struct {
	at     time.Time
	stream bool
}

type publicHoldingUpstream struct {
	slots         chan struct{}
	arrivals      chan publicHoldingArrival
	cancellations chan struct{}
	release       chan struct{}
	releaseOnce   sync.Once
	calls         atomic.Int64
	jsonCalls     atomic.Int64
	streamCalls   atomic.Int64
	canceledCalls atomic.Int64
}

func newPublicHoldingUpstream(capacity int) *publicHoldingUpstream {
	return &publicHoldingUpstream{
		slots:         make(chan struct{}, capacity),
		arrivals:      make(chan publicHoldingArrival, capacity+1),
		cancellations: make(chan struct{}, capacity+1),
		release:       make(chan struct{}),
	}
}

func (upstream *publicHoldingUpstream) CreateJSON(ctx context.Context, _ directresponses.Request) (directresponses.JSONResponse, error) {
	if err := upstream.admit(ctx, false); err != nil {
		return directresponses.JSONResponse{}, err
	}
	defer upstream.releaseSlot()
	return directresponses.JSONResponse{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       json.RawMessage(`{"id":"resp_public","object":"response","status":"completed"}`),
	}, nil
}

func (upstream *publicHoldingUpstream) CreateStream(ctx context.Context, _ directresponses.Request) (directresponses.StreamResponse, error) {
	if err := upstream.admit(ctx, true); err != nil {
		return directresponses.StreamResponse{}, err
	}
	return directresponses.StreamResponse{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"text/event-stream"}},
		Events: &publicHoldingEventSource{
			events: []directresponses.StreamEvent{
				{Type: "response.created", Data: json.RawMessage(`{"type":"response.created","sequence_number":0}`)},
				{Type: "response.output_text.delta", Data: json.RawMessage(`{"type":"response.output_text.delta","delta":"certificate","sequence_number":1}`)},
				{Type: "response.completed", Data: json.RawMessage(`{"type":"response.completed","sequence_number":2}`)},
			},
			release: upstream.releaseSlot,
		},
	}, nil
}

func (upstream *publicHoldingUpstream) admit(ctx context.Context, stream bool) error {
	select {
	case upstream.slots <- struct{}{}:
	default:
		return directresponses.ErrFastLaneFull
	}
	upstream.calls.Add(1)
	if stream {
		upstream.streamCalls.Add(1)
	} else {
		upstream.jsonCalls.Add(1)
	}
	upstream.arrivals <- publicHoldingArrival{at: time.Now(), stream: stream}
	select {
	case <-ctx.Done():
		upstream.releaseSlot()
		upstream.canceledCalls.Add(1)
		upstream.cancellations <- struct{}{}
		return ctx.Err()
	case <-upstream.release:
		return nil
	}
}

func (upstream *publicHoldingUpstream) releaseSlot() {
	<-upstream.slots
}

func (upstream *publicHoldingUpstream) releaseAll() {
	upstream.releaseOnce.Do(func() { close(upstream.release) })
}

func (*publicHoldingUpstream) CloseIdleConnections() {}

type publicHoldingEventSource struct {
	events    []directresponses.StreamEvent
	next      int
	release   func()
	closeOnce sync.Once
}

func (source *publicHoldingEventSource) Next() (directresponses.StreamEvent, error) {
	if source.next >= len(source.events) {
		return directresponses.StreamEvent{}, io.EOF
	}
	event := source.events[source.next]
	source.next++
	return event, nil
}

func (source *publicHoldingEventSource) Relay(writer io.Writer, flush func()) (directresponses.StreamStats, error) {
	defer source.Close()
	stats := directresponses.StreamStats{}
	for {
		event, err := source.Next()
		if errors.Is(err, io.EOF) {
			return stats, nil
		}
		if err != nil {
			return stats, err
		}
		written, err := event.WriteTo(writer)
		stats.Events++
		stats.Bytes += written
		if err != nil {
			return stats, err
		}
		flush()
	}
}

func (source *publicHoldingEventSource) Close() error {
	source.closeOnce.Do(source.release)
	return nil
}

type certificateRunner struct {
	calls atomic.Int64
}

func (runner *certificateRunner) Run(context.Context, domain.Job, string, func(json.RawMessage) error) (string, error) {
	runner.calls.Add(1)
	return "", errors.New("certificate runner must not execute")
}

func (*certificateRunner) Ready() error { return nil }

func newResponsesCertificateAPI(t *testing.T, upstream directresponses.Upstream) (*service.Manager, *Server, *certificateRunner, string) {
	t.Helper()
	dataDir := t.TempDir()
	jobStore, err := store.Open(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	runner := &certificateRunner{}
	manager := service.NewManager(jobStore, runner, service.Options{
		Workers: 1, QueueCapacity: 4, JobTimeout: time.Second, PromptMaxBytes: 1024,
	})
	if err := manager.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(manager.Stop)
	api := New(manager, Options{
		GatewayToken: "test-token", PromptMaxBytes: 1024, ResponsesUpstream: upstream,
	})
	return manager, api, runner, dataDir
}

func assertFastLaneUsedNoCodexOrWorkspace(t *testing.T, manager *service.Manager, runner *certificateRunner, dataDir string) {
	t.Helper()
	if counters := manager.Counters(); counters.Submitted != 0 || counters.QueueDepth != 0 || counters.Running != 0 {
		t.Fatalf("public fast lane entered durable Manager lifecycle: %#v", counters)
	}
	if calls := runner.calls.Load(); calls != 0 {
		t.Fatalf("public fast lane invoked the Codex runner %d times", calls)
	}
	entries, err := os.ReadDir(filepath.Join(dataDir, "workspaces"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("public fast lane created %d execution workspace entries", len(entries))
	}
}

type publicResourceSnapshot struct {
	fileDescriptors int
	goroutines      int
	heapInuse       uint64
}

func samplePublicResources() (publicResourceSnapshot, error) {
	fileDescriptors, err := countOpenFileDescriptors()
	if err != nil {
		return publicResourceSnapshot{}, err
	}
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	return publicResourceSnapshot{
		fileDescriptors: fileDescriptors,
		goroutines:      runtime.NumGoroutine(),
		heapInuse:       memory.HeapInuse,
	}, nil
}

func countOpenFileDescriptors() (int, error) {
	var failures []error
	for _, directory := range []string{"/proc/self/fd", "/dev/fd"} {
		descriptorDirectory, err := os.Open(directory)
		if err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", directory, err))
			continue
		}
		names, readErr := descriptorDirectory.Readdirnames(-1)
		closeErr := descriptorDirectory.Close()
		if err := errors.Join(readErr, closeErr); err == nil {
			return len(names), nil
		} else {
			failures = append(failures, fmt.Errorf("%s: %w", directory, err))
		}
	}
	return 0, fmt.Errorf("count open file descriptors: %w", errors.Join(failures...))
}

func assertPublicPeakResources(t *testing.T, baseline, peak publicResourceSnapshot, clients int) {
	t.Helper()
	if peak.fileDescriptors > baseline.fileDescriptors+2*clients+64 {
		t.Fatalf("peak file descriptors = %d from baseline %d, want increase <= %d",
			peak.fileDescriptors, baseline.fileDescriptors, 2*clients+64)
	}
	if peak.goroutines > baseline.goroutines+6*clients+128 {
		t.Fatalf("peak goroutines = %d from baseline %d, want increase <= %d",
			peak.goroutines, baseline.goroutines, 6*clients+128)
	}
	const maxHeapIncrease = 256 << 20
	if peak.heapInuse > baseline.heapInuse+maxHeapIncrease {
		t.Fatalf("peak heap in use = %.2f MiB from baseline %.2f MiB, want increase <= %.2f MiB",
			bytesToMiB(peak.heapInuse), bytesToMiB(baseline.heapInuse), bytesToMiB(maxHeapIncrease))
	}
}

func waitForPublicResourceDrain(baseline publicResourceSnapshot, timeout time.Duration) (publicResourceSnapshot, error) {
	deadline := time.Now().Add(timeout)
	var current publicResourceSnapshot
	for {
		runtime.GC()
		runtime.Gosched()
		var err error
		current, err = samplePublicResources()
		if err != nil {
			return publicResourceSnapshot{}, err
		}
		if current.fileDescriptors <= baseline.fileDescriptors+32 &&
			current.goroutines <= baseline.goroutines+32 &&
			current.heapInuse <= baseline.heapInuse+(64<<20) {
			return current, nil
		}
		if time.Now().After(deadline) {
			return current, fmt.Errorf(
				"resources did not drain: fd=%d/%d goroutines=%d/%d heap_mib=%.2f/%.2f",
				current.fileDescriptors, baseline.fileDescriptors,
				current.goroutines, baseline.goroutines,
				bytesToMiB(current.heapInuse), bytesToMiB(baseline.heapInuse),
			)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func bytesToMiB(bytes uint64) float64 {
	return float64(bytes) / (1 << 20)
}

type publicContainerCertificateConfig struct {
	enabled bool
	hold    time.Duration
}

func publicContainerCertificateConfigFromEnvironment(t *testing.T) publicContainerCertificateConfig {
	t.Helper()
	switch enabled := os.Getenv("HECATON_RESPONSES_CERTIFICATE"); enabled {
	case "":
		return publicContainerCertificateConfig{}
	case "1":
	default:
		t.Fatalf("HECATON_RESPONSES_CERTIFICATE = %q, want empty or 1", enabled)
	}
	hold := 2 * time.Second
	if value := os.Getenv("HECATON_RESPONSES_CERTIFICATE_HOLD"); value != "" {
		parsed, err := time.ParseDuration(value)
		if err != nil || parsed < 0 || parsed > 10*time.Second {
			t.Fatalf("HECATON_RESPONSES_CERTIFICATE_HOLD = %q, want 0s through 10s", value)
		}
		hold = parsed
	}
	return publicContainerCertificateConfig{enabled: true, hold: hold}
}

type containerCertificateSnapshot struct {
	cpuQuotaMicros      uint64
	cpuPeriodMicros     uint64
	cpuUsageMicros      uint64
	memoryLimit         uint64
	memoryCurrent       uint64
	memoryPeak          uint64
	oomEvents           uint64
	oomKills            uint64
	processRSS          uint64
	processRSSHighWater uint64
}

func sampleContainerCertificate() (containerCertificateSnapshot, error) {
	cpuMax, err := os.ReadFile("/sys/fs/cgroup/cpu.max")
	if err != nil {
		return containerCertificateSnapshot{}, fmt.Errorf("read cgroup cpu.max: %w", err)
	}
	cpuFields := strings.Fields(string(cpuMax))
	if len(cpuFields) != 2 || cpuFields[0] == "max" {
		return containerCertificateSnapshot{}, fmt.Errorf("cgroup cpu.max = %q, want finite quota and period", strings.TrimSpace(string(cpuMax)))
	}
	cpuQuota, err := strconv.ParseUint(cpuFields[0], 10, 64)
	if err != nil {
		return containerCertificateSnapshot{}, fmt.Errorf("parse cgroup CPU quota: %w", err)
	}
	cpuPeriod, err := strconv.ParseUint(cpuFields[1], 10, 64)
	if err != nil {
		return containerCertificateSnapshot{}, fmt.Errorf("parse cgroup CPU period: %w", err)
	}
	if cpuPeriod == 0 {
		return containerCertificateSnapshot{}, errors.New("cgroup CPU period is zero")
	}

	memoryLimit, err := readUnsignedMetric("/sys/fs/cgroup/memory.max")
	if err != nil {
		return containerCertificateSnapshot{}, err
	}
	memoryCurrent, err := readUnsignedMetric("/sys/fs/cgroup/memory.current")
	if err != nil {
		return containerCertificateSnapshot{}, err
	}
	memoryPeak, err := readUnsignedMetric("/sys/fs/cgroup/memory.peak")
	if err != nil {
		return containerCertificateSnapshot{}, err
	}
	memoryEvents, err := readNamedMetrics("/sys/fs/cgroup/memory.events")
	if err != nil {
		return containerCertificateSnapshot{}, err
	}
	cpuStats, err := readNamedMetrics("/sys/fs/cgroup/cpu.stat")
	if err != nil {
		return containerCertificateSnapshot{}, err
	}
	processRSS, processRSSHighWater, err := readProcessRSS()
	if err != nil {
		return containerCertificateSnapshot{}, err
	}
	return containerCertificateSnapshot{
		cpuQuotaMicros:      cpuQuota,
		cpuPeriodMicros:     cpuPeriod,
		cpuUsageMicros:      cpuStats["usage_usec"],
		memoryLimit:         memoryLimit,
		memoryCurrent:       memoryCurrent,
		memoryPeak:          memoryPeak,
		oomEvents:           memoryEvents["oom"],
		oomKills:            memoryEvents["oom_kill"],
		processRSS:          processRSS,
		processRSSHighWater: processRSSHighWater,
	}, nil
}

func readUnsignedMetric(path string) (uint64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, fmt.Errorf("read %s: %w", path, err)
	}
	value := strings.TrimSpace(string(data))
	if value == "max" {
		return 0, fmt.Errorf("%s is unlimited", path)
	}
	parsed, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", path, err)
	}
	return parsed, nil
}

func readNamedMetrics(path string) (map[string]uint64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	metrics := make(map[string]uint64)
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			return nil, fmt.Errorf("parse %s line %q", path, line)
		}
		value, parseErr := strconv.ParseUint(fields[1], 10, 64)
		if parseErr != nil {
			return nil, fmt.Errorf("parse %s metric %q: %w", path, fields[0], parseErr)
		}
		metrics[fields[0]] = value
	}
	return metrics, nil
}

func readProcessRSS() (uint64, uint64, error) {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, 0, fmt.Errorf("read process status: %w", err)
	}
	metrics := make(map[string]uint64)
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 3 || fields[2] != "kB" {
			continue
		}
		name := strings.TrimSuffix(fields[0], ":")
		if name != "VmRSS" && name != "VmHWM" {
			continue
		}
		value, parseErr := strconv.ParseUint(fields[1], 10, 64)
		if parseErr != nil {
			return 0, 0, fmt.Errorf("parse process %s: %w", name, parseErr)
		}
		metrics[name] = value << 10
	}
	if metrics["VmRSS"] == 0 || metrics["VmHWM"] == 0 {
		return 0, 0, errors.New("process status is missing VmRSS or VmHWM")
	}
	return metrics["VmRSS"], metrics["VmHWM"], nil
}

func assertContainerCertificate(t *testing.T, snapshot containerCertificateSnapshot) {
	t.Helper()
	if snapshot.cpuPeriodMicros == 0 || snapshot.cpuQuotaMicros != 4*snapshot.cpuPeriodMicros {
		t.Fatalf("container CPU quota = %d/%d, want exactly 4 CPUs", snapshot.cpuQuotaMicros, snapshot.cpuPeriodMicros)
	}
	if snapshot.memoryLimit != 8<<30 {
		t.Fatalf("container memory limit = %d, want %d", snapshot.memoryLimit, uint64(8<<30))
	}
	if snapshot.oomEvents != 0 || snapshot.oomKills != 0 {
		t.Fatalf("container OOM counters = oom %d, oom_kill %d", snapshot.oomEvents, snapshot.oomKills)
	}
	if snapshot.processRSSHighWater >= 4<<30 {
		t.Fatalf("process RSS high-water = %d, want below %d", snapshot.processRSSHighWater, uint64(4<<30))
	}
}
