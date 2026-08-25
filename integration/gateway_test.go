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
	for time.Now().Before(deadline) {
		job, getErr := manager.Get(submitted.ID)
		if getErr == nil && job.Status == domain.StatusSucceeded {
			if job.Result != "fake completed: hello" || job.EventCount != 3 {
				t.Fatalf("completed job = %#v", job)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	job, _ := manager.Get(submitted.ID)
	t.Fatalf("job did not complete: %#v", job)
}
