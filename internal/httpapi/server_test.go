package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zfusx/hecaton/internal/capacity"
	"github.com/zfusx/hecaton/internal/domain"
	"github.com/zfusx/hecaton/internal/service"
	"github.com/zfusx/hecaton/internal/store"
)

type apiRunner struct{}

func (*apiRunner) Run(_ context.Context, _ domain.Job, _ string, emit func(json.RawMessage) error) (string, error) {
	if err := emit(json.RawMessage(`{"type":"done"}`)); err != nil {
		return "", err
	}
	return "ok", nil
}

func (*apiRunner) Ready() error { return nil }

func TestAPIAuthenticationJobsAndEvents(t *testing.T) {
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
	server := New(manager, Options{
		GatewayToken: "test-token", PromptMaxBytes: 1024,
		Capacity: capacity.Input{WorkerSlots: 1, AvgJobSeconds: 60, AvgModelCallsPerJob: 1, AvgTokensPerJob: 1},
	}).Handler()

	unauthorized := httptest.NewRecorder()
	server.ServeHTTP(unauthorized, httptest.NewRequest(http.MethodGet, "/v1/capacity", nil))
	if unauthorized.Code != http.StatusUnauthorized {
		t.Fatalf("unauthorized status = %d", unauthorized.Code)
	}

	request := authorizedRequest(http.MethodPost, "/v1/jobs", `{"prompt":"test","idempotency_key":"same"}`)
	response := httptest.NewRecorder()
	server.ServeHTTP(response, request)
	if response.Code != http.StatusAccepted {
		t.Fatalf("submit status = %d, body = %s", response.Code, response.Body.String())
	}
	var job domain.Job
	if err := json.Unmarshal(response.Body.Bytes(), &job); err != nil {
		t.Fatal(err)
	}

	duplicate := httptest.NewRecorder()
	server.ServeHTTP(duplicate, authorizedRequest(http.MethodPost, "/v1/jobs", `{"prompt":"test","idempotency_key":"same"}`))
	if duplicate.Code != http.StatusOK {
		t.Fatalf("duplicate status = %d, body = %s", duplicate.Code, duplicate.Body.String())
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		stored, getErr := manager.Get(job.ID)
		if getErr == nil && stored.Status == domain.StatusSucceeded {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	events := httptest.NewRecorder()
	server.ServeHTTP(events, authorizedRequest(http.MethodGet, "/v1/jobs/"+job.ID+"/events", nil))
	if events.Code != http.StatusOK || !strings.Contains(events.Body.String(), "event: codex") ||
		!strings.Contains(events.Body.String(), "event: terminal") {
		t.Fatalf("events response = %d, %s", events.Code, events.Body.String())
	}
}

func TestAPIRejectsUnknownFieldsAndIdempotencyMismatch(t *testing.T) {
	jobStore, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	manager := service.NewManager(jobStore, &apiRunner{}, service.Options{
		Workers: 1, QueueCapacity: 2, JobTimeout: time.Second, PromptMaxBytes: 1024,
	})
	if err := manager.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(manager.Stop)
	server := New(manager, Options{GatewayToken: "test-token", PromptMaxBytes: 1024}).Handler()

	unknown := httptest.NewRecorder()
	server.ServeHTTP(unknown, authorizedRequest(http.MethodPost, "/v1/jobs", `{"prompt":"x","unknown":true}`))
	if unknown.Code != http.StatusBadRequest {
		t.Fatalf("unknown-field status = %d", unknown.Code)
	}
	mismatchRequest := authorizedRequest(http.MethodPost, "/v1/jobs", `{"prompt":"x","idempotency_key":"body"}`)
	mismatchRequest.Header.Set("Idempotency-Key", "header")
	mismatch := httptest.NewRecorder()
	server.ServeHTTP(mismatch, mismatchRequest)
	if mismatch.Code != http.StatusBadRequest {
		t.Fatalf("mismatch status = %d", mismatch.Code)
	}
}

func authorizedRequest(method, target string, body any) *http.Request {
	var reader io.Reader
	switch value := body.(type) {
	case string:
		reader = strings.NewReader(value)
	case []byte:
		reader = bytes.NewReader(value)
	case nil:
	default:
		panic("unsupported test body")
	}
	request := httptest.NewRequest(method, target, reader)
	request.Header.Set("Authorization", "Bearer test-token")
	request.Header.Set("Content-Type", "application/json")
	return request
}
