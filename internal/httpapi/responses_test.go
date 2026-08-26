package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
	directresponses "github.com/zfusx/hecaton/internal/responses"
	"github.com/zfusx/hecaton/internal/service"
	"github.com/zfusx/hecaton/internal/store"
)

func TestResponsesNonStreamingUsesDurableJobLifecycle(t *testing.T) {
	manager, handler := newResponsesTestServer(t)
	request := authorizedRequest(http.MethodPost, "/v1/responses", `{"model":"test-model","input":"inspect this"}`)
	request.Header.Set("Idempotency-Key", "response-replay")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("create response status = %d, body = %s", response.Code, response.Body.String())
	}
	if lane := response.Header().Get(responsesLaneHeader); lane != responsesLaneDurable {
		t.Fatalf("execution lane = %q, want durable", lane)
	}

	var created responseObject
	if err := json.Unmarshal(response.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.Status != "completed" || created.Model != "test-model" || len(created.Output) != 1 ||
		len(created.Output[0].Content) != 1 || created.Output[0].Content[0].Text != "ok" {
		t.Fatalf("created response = %#v", created)
	}
	if !strings.HasPrefix(created.ID, "resp_") || created.CompletedAt == nil || created.Usage != nil {
		t.Fatalf("created metadata = %#v", created)
	}

	jobID := strings.TrimPrefix(created.ID, "resp_")
	job, err := manager.Get(jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != domain.StatusSucceeded || job.Prompt != "inspect this" || job.Model != "test-model" ||
		job.Sandbox != "workspace-write" || job.IdempotencyKey != "response-replay" || job.EventCount != 2 {
		t.Fatalf("durable job = %#v", job)
	}

	replayRequest := authorizedRequest(http.MethodPost, "/v1/responses", `{"model":"test-model","input":"inspect this"}`)
	replayRequest.Header.Set("Idempotency-Key", "response-replay")
	replay := httptest.NewRecorder()
	handler.ServeHTTP(replay, replayRequest)
	if replay.Code != http.StatusOK {
		t.Fatalf("replay status = %d, body = %s", replay.Code, replay.Body.String())
	}
	var replayed responseObject
	if err := json.Unmarshal(replay.Body.Bytes(), &replayed); err != nil {
		t.Fatal(err)
	}
	if replayed.ID != created.ID || manager.Counters().Submitted != 1 {
		t.Fatalf("replayed response = %#v, counters = %#v", replayed, manager.Counters())
	}
	conflictRequest := authorizedRequest(http.MethodPost, "/v1/responses", `{"model":"test-model","input":"different"}`)
	conflictRequest.Header.Set("Idempotency-Key", "response-replay")
	conflict := httptest.NewRecorder()
	handler.ServeHTTP(conflict, conflictRequest)
	if conflict.Code != http.StatusConflict {
		t.Fatalf("conflict status = %d, body = %s", conflict.Code, conflict.Body.String())
	}
	var conflictError responsesError
	if err := json.Unmarshal(conflict.Body.Bytes(), &conflictError); err != nil {
		t.Fatal(err)
	}
	if conflictError.Error.Type != "invalid_request_error" || conflictError.Error.Code != "idempotency_conflict" {
		t.Fatalf("conflict error = %#v", conflictError)
	}
}

func TestResponsesHybridDirectJSONBypassesManager(t *testing.T) {
	upstream := &routingResponsesUpstream{jsonResponse: directresponses.JSONResponse{
		StatusCode: http.StatusCreated,
		Header: http.Header{
			"Content-Type": {"application/json"},
			"X-Request-Id": {"upstream-request"},
			"Set-Cookie":   {"must-not-pass"},
		},
		Body: json.RawMessage(`{"id":"resp_upstream","object":"response","status":"completed"}`),
	}}
	manager, handler := newResponsesTestServerWithUpstream(t, upstream)
	request := authorizedRequest(http.MethodPost, "/v1/responses",
		`{"model":"test-model","input":"direct answer"}`)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)

	if response.Code != http.StatusCreated || response.Header().Get(responsesLaneHeader) != responsesLaneDirect ||
		response.Header().Get("X-Request-Id") != "upstream-request" || response.Header().Get("Set-Cookie") != "" {
		t.Fatalf("direct response = status %d, headers %#v, body %s",
			response.Code, response.Header(), response.Body.String())
	}
	if response.Body.String() != string(upstream.jsonResponse.Body) {
		t.Fatalf("direct body = %s", response.Body.String())
	}
	if manager.Counters().Submitted != 0 || len(upstream.jsonRequests) != 1 ||
		upstream.jsonRequests[0].Model != "test-model" || upstream.jsonRequests[0].Input != "direct answer" {
		t.Fatalf("manager counters = %#v, upstream requests = %#v", manager.Counters(), upstream.jsonRequests)
	}
}

func TestResponsesHybridIdempotencySelectsDurableLane(t *testing.T) {
	upstream := &routingResponsesUpstream{jsonError: errors.New("direct lane must not be called")}
	manager, handler := newResponsesTestServerWithUpstream(t, upstream)
	request := authorizedRequest(http.MethodPost, "/v1/responses",
		`{"model":"test-model","input":"durable answer"}`)
	request.Header.Set("Idempotency-Key", "durable-answer")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)

	if response.Code != http.StatusOK || response.Header().Get(responsesLaneHeader) != responsesLaneDurable {
		t.Fatalf("durable response = status %d, headers %#v, body %s",
			response.Code, response.Header(), response.Body.String())
	}
	if manager.Counters().Submitted != 1 || len(upstream.jsonRequests) != 0 || len(upstream.streamRequests) != 0 {
		t.Fatalf("manager counters = %#v, upstream = %#v", manager.Counters(), upstream)
	}
}

func TestResponsesHybridDirectStreamRelaysTypedEvents(t *testing.T) {
	source := &routingEventSource{events: []directresponses.StreamEvent{
		{Type: "response.created", Data: json.RawMessage(`{"type":"response.created","sequence_number":0}`)},
		{Type: "response.output_text.delta", Data: json.RawMessage(`{"type":"response.output_text.delta","delta":"hello","sequence_number":1}`)},
		{Type: "response.completed", Data: json.RawMessage(`{"type":"response.completed","sequence_number":2}`)},
	}}
	upstream := &routingResponsesUpstream{streamResponse: directresponses.StreamResponse{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"text/event-stream"}},
		Events:     source,
	}}
	manager, handler := newResponsesTestServerWithUpstream(t, upstream)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, authorizedRequest(http.MethodPost, "/v1/responses",
		`{"model":"test-model","input":"stream direct","stream":true}`))

	if response.Code != http.StatusOK || response.Header().Get(responsesLaneHeader) != responsesLaneDirect ||
		response.Header().Get("Content-Type") != "text/event-stream" || !source.closed {
		t.Fatalf("stream response = status %d, headers %#v, closed %t, body %s",
			response.Code, response.Header(), source.closed, response.Body.String())
	}
	for _, eventType := range []string{"response.created", "response.output_text.delta", "response.completed"} {
		if !strings.Contains(response.Body.String(), "event: "+eventType+"\n") {
			t.Fatalf("stream is missing %s: %s", eventType, response.Body.String())
		}
	}
	if manager.Counters().Submitted != 0 || len(upstream.streamRequests) != 1 {
		t.Fatalf("manager counters = %#v, stream requests = %#v", manager.Counters(), upstream.streamRequests)
	}
}

func TestResponsesHybridDirectErrorsAreClassified(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		status     int
		code       string
		retryAfter string
	}{
		{name: "full", err: directresponses.ErrFastLaneFull, status: http.StatusTooManyRequests, code: "fast_lane_full", retryAfter: "1"},
		{name: "unavailable", err: directresponses.ErrUpstreamUnavailable, status: http.StatusBadGateway, code: "upstream_unavailable"},
		{name: "timeout", err: directresponses.ErrUpstreamTimeout, status: http.StatusGatewayTimeout, code: "upstream_timeout"},
		{name: "oversized", err: directresponses.ErrResponseTooLarge, status: http.StatusBadGateway, code: "upstream_response_too_large"},
		{name: "malformed", err: directresponses.ErrInvalidUpstreamResponse, status: http.StatusBadGateway, code: "invalid_upstream_response"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			upstream := &routingResponsesUpstream{jsonError: test.err}
			manager, handler := newResponsesTestServerWithUpstream(t, upstream)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, authorizedRequest(http.MethodPost, "/v1/responses",
				`{"model":"test-model","input":"direct"}`))
			if response.Code != test.status || response.Header().Get("Retry-After") != test.retryAfter ||
				response.Header().Get(responsesLaneHeader) != responsesLaneDirect {
				t.Fatalf("response = status %d, headers %#v, body %s", response.Code, response.Header(), response.Body.String())
			}
			var apiError responsesError
			if err := json.Unmarshal(response.Body.Bytes(), &apiError); err != nil {
				t.Fatal(err)
			}
			if apiError.Error.Code != test.code || manager.Counters().Submitted != 0 {
				t.Fatalf("error = %#v, counters = %#v", apiError, manager.Counters())
			}
		})
	}
}

func TestResponsesHybridUpstreamHTTPErrorsPassThrough(t *testing.T) {
	body := json.RawMessage(`{"error":{"message":"rate limited","type":"rate_limit_error","param":null,"code":"rate_limit_exceeded"}}`)
	tests := []struct {
		name     string
		request  string
		upstream *routingResponsesUpstream
	}{
		{
			name:    "json",
			request: `{"model":"test-model","input":"direct"}`,
			upstream: &routingResponsesUpstream{jsonResponse: directresponses.JSONResponse{
				StatusCode: http.StatusTooManyRequests,
				Header:     http.Header{"Content-Type": {"application/json"}, "Retry-After": {"7"}},
				Body:       body,
			}},
		},
		{
			name:    "stream",
			request: `{"model":"test-model","input":"direct","stream":true}`,
			upstream: &routingResponsesUpstream{streamResponse: directresponses.StreamResponse{
				StatusCode: http.StatusTooManyRequests,
				Header:     http.Header{"Content-Type": {"application/json"}, "Retry-After": {"7"}},
				JSONBody:   body,
			}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			manager, handler := newResponsesTestServerWithUpstream(t, test.upstream)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, authorizedRequest(http.MethodPost, "/v1/responses", test.request))
			if response.Code != http.StatusTooManyRequests || response.Body.String() != string(body) ||
				response.Header().Get("Retry-After") != "7" ||
				response.Header().Get(responsesLaneHeader) != responsesLaneDirect {
				t.Fatalf("response = status %d, headers %#v, body %s", response.Code, response.Header(), response.Body.String())
			}
			if manager.Counters().Submitted != 0 {
				t.Fatalf("upstream error fell back to Manager: %#v", manager.Counters())
			}
		})
	}
}

func TestResponsesHybridShutdownRejectsNewDirectWork(t *testing.T) {
	upstream := &routingResponsesUpstream{}
	manager, api := newResponsesTestAPI(t, upstream)
	api.BeginShutdown()

	response := httptest.NewRecorder()
	api.Handler().ServeHTTP(response, authorizedRequest(http.MethodPost, "/v1/responses",
		`{"model":"test-model","input":"do not start"}`))
	if response.Code != http.StatusServiceUnavailable ||
		response.Header().Get(responsesLaneHeader) != responsesLaneDirect {
		t.Fatalf("response = status %d, headers %#v, body %s", response.Code, response.Header(), response.Body.String())
	}
	var apiError responsesError
	if err := json.Unmarshal(response.Body.Bytes(), &apiError); err != nil {
		t.Fatal(err)
	}
	if apiError.Error.Code != "service_unavailable" || manager.Counters().Submitted != 0 ||
		len(upstream.jsonRequests) != 0 || len(upstream.streamRequests) != 0 {
		t.Fatalf("error = %#v, counters = %#v, upstream = %#v", apiError, manager.Counters(), upstream)
	}

	ready := httptest.NewRecorder()
	api.Handler().ServeHTTP(ready, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if ready.Code != http.StatusServiceUnavailable {
		t.Fatalf("readiness = status %d, body %s", ready.Code, ready.Body.String())
	}
}

func TestResponsesStreamingEmitsTruthfulTypedEvents(t *testing.T) {
	_, handler := newResponsesTestServer(t)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, authorizedRequest(http.MethodPost, "/v1/responses",
		`{"model":"test-model","input":"stream this","stream":true}`))
	if response.Code != http.StatusOK {
		t.Fatalf("stream status = %d, body = %s", response.Code, response.Body.String())
	}
	if contentType := response.Header().Get("Content-Type"); contentType != "text/event-stream" {
		t.Fatalf("content type = %q", contentType)
	}
	body := response.Body.String()
	for _, eventType := range []string{
		"response.created", "response.output_item.added", "response.content_part.added",
		"response.output_text.delta", "response.output_text.done", "response.content_part.done",
		"response.output_item.done", "response.completed",
	} {
		if !strings.Contains(body, "event: "+eventType+"\n") || !strings.Contains(body, `"type":"`+eventType+`"`) {
			t.Fatalf("stream is missing %s: %s", eventType, body)
		}
	}
	sequence := uint64(0)
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var event struct {
			Sequence uint64 `json:"sequence_number"`
		}
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &event); err != nil {
			t.Fatal(err)
		}
		sequence++
		if event.Sequence != sequence {
			t.Fatalf("sequence = %d, want %d: %s", event.Sequence, sequence, body)
		}
	}
	if sequence < 8 || !strings.Contains(body, `"delta":"ok"`) {
		t.Fatalf("stream payload = %s", body)
	}
	if strings.Contains(body, `"type":"done"`) {
		t.Fatalf("Codex progress leaked into Responses stream: %s", body)
	}
}

func TestResponsesRejectUnsupportedAndInvalidRequestsBeforeSubmit(t *testing.T) {
	upstream := &routingResponsesUpstream{}
	manager, handler := newResponsesTestServerWithUpstream(t, upstream)
	tests := []struct {
		name  string
		body  string
		code  string
		param string
	}{
		{name: "tools", body: `{"model":"test-model","input":"x","tools":[]}`, code: "unsupported_parameter", param: "tools"},
		{name: "multimodal", body: `{"model":"test-model","input":[]}`, code: "invalid_type", param: "input"},
		{name: "missing model", body: `{"input":"x"}`, code: "required_parameter", param: "model"},
		{name: "empty model", body: `{"model":"","input":"x"}`, code: "invalid_value", param: "model"},
		{name: "blank model", body: `{"model":"  ","input":"x"}`, code: "invalid_value", param: "model"},
		{name: "blank input", body: `{"model":"test-model","input":"   "}`, code: "invalid_value", param: "input"},
		{name: "null stream", body: `{"model":"test-model","input":"x","stream":null}`, code: "invalid_type", param: "stream"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, authorizedRequest(http.MethodPost, "/v1/responses", test.body))
			if response.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
			}
			var apiError responsesError
			if err := json.Unmarshal(response.Body.Bytes(), &apiError); err != nil {
				t.Fatal(err)
			}
			if apiError.Error.Type != "invalid_request_error" || apiError.Error.Code != test.code ||
				apiError.Error.Param == nil || *apiError.Error.Param != test.param {
				t.Fatalf("error = %#v", apiError)
			}
		})
	}
	if manager.Counters().Submitted != 0 {
		t.Fatalf("invalid requests submitted jobs: %#v", manager.Counters())
	}
	if len(upstream.jsonRequests) != 0 || len(upstream.streamRequests) != 0 {
		t.Fatalf("invalid requests reached direct upstream: %#v", upstream)
	}
}

func TestResponsesAuthenticationUsesOpenAIErrorEnvelope(t *testing.T) {
	_, handler := newResponsesTestServer(t)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/v1/responses",
		strings.NewReader(`{"model":"test-model","input":"x"}`)))
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	var apiError responsesError
	if err := json.Unmarshal(response.Body.Bytes(), &apiError); err != nil {
		t.Fatal(err)
	}
	if apiError.Error.Type != "authentication_error" || apiError.Error.Code != "invalid_api_key" ||
		apiError.Error.Param != nil {
		t.Fatalf("error = %#v", apiError)
	}
}

func TestResponsesQueueFullUsesOpenAIErrorEnvelope(t *testing.T) {
	jobStore, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	runner := &blockingResponsesRunner{started: make(chan struct{}, 1), release: make(chan struct{})}
	manager := service.NewManager(jobStore, runner, service.Options{
		Workers: 1, QueueCapacity: 1, JobTimeout: time.Second, PromptMaxBytes: 1024,
	})
	if err := manager.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(manager.Stop)
	if _, _, err := manager.Submit(domain.SubmitRequest{Prompt: "running"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-runner.started:
	case <-time.After(time.Second):
		t.Fatal("runner did not start")
	}
	if _, _, err := manager.Submit(domain.SubmitRequest{Prompt: "waiting"}); err != nil {
		t.Fatal(err)
	}

	handler := New(manager, Options{GatewayToken: "test-token", PromptMaxBytes: 1024}).Handler()
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, authorizedRequest(http.MethodPost, "/v1/responses",
		`{"model":"test-model","input":"rejected"}`))
	close(runner.release)
	if response.Code != http.StatusTooManyRequests || response.Header().Get("Retry-After") != "1" {
		t.Fatalf("status = %d, headers = %#v, body = %s", response.Code, response.Header(), response.Body.String())
	}
	var apiError responsesError
	if err := json.Unmarshal(response.Body.Bytes(), &apiError); err != nil {
		t.Fatal(err)
	}
	if apiError.Error.Type != "rate_limit_error" || apiError.Error.Code != "queue_full" {
		t.Fatalf("error = %#v", apiError)
	}
}

func TestResponsesStreamingFailureHasNoOutputEvents(t *testing.T) {
	jobStore, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	manager := service.NewManager(jobStore, &failingResponsesRunner{}, service.Options{
		Workers: 1, QueueCapacity: 1, JobTimeout: time.Second, PromptMaxBytes: 1024,
	})
	if err := manager.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(manager.Stop)
	handler := New(manager, Options{GatewayToken: "test-token", PromptMaxBytes: 1024}).Handler()
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, authorizedRequest(http.MethodPost, "/v1/responses",
		`{"model":"test-model","input":"fail","stream":true}`))
	body := response.Body.String()
	if response.Code != http.StatusOK || !strings.Contains(body, "event: response.failed\n") ||
		!strings.Contains(body, `"status":"failed"`) || strings.Contains(body, "event: response.output_text.delta\n") {
		t.Fatalf("failed stream = %d, %s", response.Code, body)
	}
}

func newResponsesTestServer(t *testing.T) (*service.Manager, http.Handler) {
	return newResponsesTestServerWithUpstream(t, nil)
}

func newResponsesTestServerWithUpstream(t *testing.T, upstream directresponses.Upstream) (*service.Manager, http.Handler) {
	manager, api := newResponsesTestAPI(t, upstream)
	return manager, api.Handler()
}

func newResponsesTestAPI(t *testing.T, upstream directresponses.Upstream) (*service.Manager, *Server) {
	t.Helper()
	jobStore, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	manager := service.NewManager(jobStore, &apiRunner{}, service.Options{
		Workers: 1, QueueCapacity: 4, JobTimeout: time.Second, PromptMaxBytes: 1024,
	})
	if err := manager.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(manager.Stop)
	api := New(manager, Options{
		GatewayToken: "test-token", PromptMaxBytes: 1024, ResponsesUpstream: upstream,
	})
	return manager, api
}

type routingResponsesUpstream struct {
	jsonResponse   directresponses.JSONResponse
	streamResponse directresponses.StreamResponse
	jsonError      error
	streamError    error
	jsonRequests   []directresponses.Request
	streamRequests []directresponses.Request
}

func (upstream *routingResponsesUpstream) CreateJSON(_ context.Context, request directresponses.Request) (directresponses.JSONResponse, error) {
	upstream.jsonRequests = append(upstream.jsonRequests, request)
	return upstream.jsonResponse, upstream.jsonError
}

func (upstream *routingResponsesUpstream) CreateStream(_ context.Context, request directresponses.Request) (directresponses.StreamResponse, error) {
	upstream.streamRequests = append(upstream.streamRequests, request)
	return upstream.streamResponse, upstream.streamError
}

func (*routingResponsesUpstream) CloseIdleConnections() {}

type routingEventSource struct {
	events []directresponses.StreamEvent
	next   int
	closed bool
}

func (source *routingEventSource) Next() (directresponses.StreamEvent, error) {
	if source.next >= len(source.events) {
		return directresponses.StreamEvent{}, io.EOF
	}
	event := source.events[source.next]
	source.next++
	return event, nil
}

func (source *routingEventSource) Relay(writer io.Writer, flush func()) (directresponses.StreamStats, error) {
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

func (source *routingEventSource) Close() error {
	source.closed = true
	return nil
}

type blockingResponsesRunner struct {
	started chan struct{}
	release chan struct{}
}

func (r *blockingResponsesRunner) Run(ctx context.Context, _ domain.Job, _ string, _ func(json.RawMessage) error) (string, error) {
	select {
	case r.started <- struct{}{}:
	default:
	}
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-r.release:
		return "ok", nil
	}
}

func (*blockingResponsesRunner) Ready() error { return nil }

type failingResponsesRunner struct{}

func (*failingResponsesRunner) Run(context.Context, domain.Job, string, func(json.RawMessage) error) (string, error) {
	return "", errors.New("fake runner failure")
}

func (*failingResponsesRunner) Ready() error { return nil }
