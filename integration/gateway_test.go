package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
	"github.com/zfusx/hecaton/internal/httpapi"
	"github.com/zfusx/hecaton/internal/runner"
	"github.com/zfusx/hecaton/internal/service"
	"github.com/zfusx/hecaton/internal/store"
)

func TestGatewayWithFakeCodexBinary(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test uses a POSIX fake executable")
	}
	root := t.TempDir()
	bin := filepath.Join(root, "fake-codex")
	script := `#!/bin/sh
prompt=$(cat)
out=""
while [ "$#" -gt 0 ]; do
  if [ "$1" = "--output-last-message" ]; then shift; out="$1"; fi
  shift
done
printf '{"type":"thread.started"}\n'
printf '{"type":"item.completed"}\n'
printf 'fake completed: %s' "$prompt" > "$out"
`
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	jobStore, err := store.Open(filepath.Join(root, "data"))
	if err != nil {
		t.Fatal(err)
	}
	jobRunner := runner.New(runner.Options{
		Bin: bin, CodexHome: filepath.Join(root, "home"), AuthMode: "subscription",
		LineMaxBytes: 64 * 1024, ResultMaxBytes: 64 * 1024,
	})
	manager := service.NewManager(jobStore, jobRunner, service.Options{
		Workers: 2, QueueCapacity: 8, JobTimeout: 5 * time.Second, PromptMaxBytes: 1024, MaxEventsPerJob: 100,
	})
	if err := manager.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(manager.Stop)
	handler := httpapi.New(manager, httpapi.Options{GatewayToken: "integration", PromptMaxBytes: 1024}).Handler()

	request := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(`{"prompt":"hello"}`))
	request.Header.Set("Authorization", "Bearer integration")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusAccepted {
		t.Fatalf("submit = %d: %s", response.Code, response.Body.String())
	}
	var submitted domain.Job
	if err := json.Unmarshal(response.Body.Bytes(), &submitted); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(8 * time.Second)
	completed := false
	for time.Now().Before(deadline) {
		job, getErr := manager.Get(submitted.ID)
		if getErr == nil && job.Status == domain.StatusSucceeded {
			if job.Result != "fake completed: hello" || job.EventCount != 3 {
				t.Fatalf("completed job = %#v", job)
			}
			completed = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !completed {
		job, _ := manager.Get(submitted.ID)
		t.Fatalf("job did not complete: %#v", job)
	}

	responsesRequest := httptest.NewRequest(http.MethodPost, "/v1/responses",
		strings.NewReader(`{"model":"test-model","input":"response hello"}`))
	responsesRequest.Header.Set("Authorization", "Bearer integration")
	responsesResponse := httptest.NewRecorder()
	handler.ServeHTTP(responsesResponse, responsesRequest)
	if responsesResponse.Code != http.StatusOK {
		t.Fatalf("create response = %d: %s", responsesResponse.Code, responsesResponse.Body.String())
	}
	var createdResponse struct {
		ID     string `json:"id"`
		Status string `json:"status"`
		Model  string `json:"model"`
		Output []struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"output"`
	}
	if err := json.Unmarshal(responsesResponse.Body.Bytes(), &createdResponse); err != nil {
		t.Fatal(err)
	}
	if createdResponse.Status != "completed" || createdResponse.Model != "test-model" ||
		len(createdResponse.Output) != 1 || len(createdResponse.Output[0].Content) != 1 ||
		createdResponse.Output[0].Content[0].Text != "fake completed: response hello" {
		t.Fatalf("created response = %#v", createdResponse)
	}
	responseJob, err := manager.Get(strings.TrimPrefix(createdResponse.ID, "resp_"))
	if err != nil {
		t.Fatal(err)
	}
	if responseJob.Status != domain.StatusSucceeded || responseJob.EventCount != 3 {
		t.Fatalf("response job = %#v", responseJob)
	}
}

func TestResponsesFacadeWithFakeAppServer(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test uses a POSIX fake executable")
	}
	root := t.TempDir()
	bin := filepath.Join(root, "fake-app-server-codex")
	script := `#!/bin/sh
case "$*" in
  *app-server*--help*) exit 0 ;;
esac
trap 'exit 0' TERM
IFS= read -r initialize
printf '{"id":0,"result":{"userAgent":"fake","platformFamily":"unix","platformOs":"linux","codexHome":"/fake"}}\n'
IFS= read -r initialized
IFS= read -r thread_start
printf '{"method":"thread/started","params":{"thread":{"id":"thread-1"}}}\n'
printf '{"id":1,"result":{"thread":{"id":"thread-1"}}}\n'
IFS= read -r turn_start
printf '{"id":2,"result":{"turn":{"id":"turn-1","items":[],"status":"inProgress"}}}\n'
printf '{"method":"item/completed","params":{"threadId":"thread-1","turnId":"turn-1","completedAtMs":1,"item":{"id":"item-1","type":"agentMessage","text":"fake app-server completed"}}}\n'
printf '{"method":"turn/completed","params":{"threadId":"thread-1","turn":{"id":"turn-1","items":[{"id":"item-1","type":"agentMessage","text":"fake app-server completed"}],"status":"completed"}}}\n'
while :; do sleep 1; done
`
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	jobStore, err := store.Open(filepath.Join(root, "data"))
	if err != nil {
		t.Fatal(err)
	}
	jobRunner := runner.NewAppServer(runner.Options{
		Bin: bin, CodexHome: filepath.Join(root, "home"), AuthMode: "subscription",
		LineMaxBytes: 64 * 1024, ResultMaxBytes: 64 * 1024,
	})
	manager := service.NewManager(jobStore, jobRunner, service.Options{
		Workers: 1, QueueCapacity: 4, JobTimeout: 5 * time.Second, PromptMaxBytes: 1024, MaxEventsPerJob: 100,
	})
	if err := manager.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(manager.Stop)
	handler := httpapi.New(manager, httpapi.Options{GatewayToken: "integration", PromptMaxBytes: 1024}).Handler()

	request := httptest.NewRequest(http.MethodPost, "/v1/responses",
		strings.NewReader(`{"model":"test-model","input":"hello app server"}`))
	request.Header.Set("Authorization", "Bearer integration")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("create response = %d: %s", response.Code, response.Body.String())
	}
	var created struct {
		ID     string `json:"id"`
		Status string `json:"status"`
		Output []struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"output"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.Status != "completed" || len(created.Output) != 1 ||
		len(created.Output[0].Content) != 1 ||
		created.Output[0].Content[0].Text != "fake app-server completed" {
		t.Fatalf("created response = %#v", created)
	}
	job, err := manager.Get(strings.TrimPrefix(created.ID, "resp_"))
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != domain.StatusSucceeded || job.EventCount != 4 {
		t.Fatalf("completed app-server job = %#v", job)
	}
}
