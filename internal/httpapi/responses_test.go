package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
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
	manager, handler := newResponsesTestServer(t)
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
	handler := New(manager, Options{GatewayToken: "test-token", PromptMaxBytes: 1024}).Handler()
	return manager, handler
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
