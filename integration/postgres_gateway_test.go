package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
	"github.com/zfusx/hecaton/internal/httpapi"
	"github.com/zfusx/hecaton/internal/runner"
	"github.com/zfusx/hecaton/internal/service"
	"github.com/zfusx/hecaton/internal/store/postgres"
)

func TestPostgresGatewayTwoReplicasWithFakeCodex(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test uses POSIX fake Codex executables")
	}
	credentialFile := os.Getenv("HECATON_POSTGRES_TEST_DSN_FILE")
	if credentialFile == "" {
		t.Skip("HECATON_POSTGRES_TEST_DSN_FILE is not set")
	}

	root := t.TempDir()
	markerDir := filepath.Join(root, "markers")
	if err := os.Mkdir(markerDir, 0o700); err != nil {
		t.Fatal(err)
	}
	release := filepath.Join(root, "release")
	binA := writeBlockingFakeCodex(t, root, markerDir, release, "a")
	binB := writeBlockingFakeCodex(t, root, markerDir, release, "b")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	options := postgres.DefaultRuntimeOptions(credentialFile, 8)
	options.AllowInsecureLoopback = true
	options.ConnectTimeout = 2 * time.Second
	options.ProbeTimeout = 3 * time.Second
	runtimeA, err := postgres.OpenRuntime(ctx, options)
	if err != nil {
		t.Fatalf("open runtime A: %v", err)
	}
	t.Cleanup(func() { _ = runtimeA.Close() })
	runtimeB, err := postgres.OpenRuntime(ctx, options)
	if err != nil {
		t.Fatalf("open runtime B: %v", err)
	}
	t.Cleanup(func() { _ = runtimeB.Close() })

	managerA := newPostgresTestManager(t, ctx, runtimeA, root, "a", binA)
	managerB := newPostgresTestManager(t, ctx, runtimeB, root, "b", binB)
	t.Cleanup(func() { managerA.Stop() })
	t.Cleanup(func() { managerB.Stop() })
	// This cleanup runs before manager shutdown, so an early assertion cannot
	// leave either fake subprocess waiting at the deterministic execution gate.
	t.Cleanup(func() { _ = os.WriteFile(release, nil, 0o600) })

	serverA := httptest.NewServer(httpapi.New(managerA, httpapi.Options{GatewayToken: "integration", PromptMaxBytes: 1024}).Handler())
	t.Cleanup(serverA.Close)
	serverB := httptest.NewServer(httpapi.New(managerB, httpapi.Options{GatewayToken: "integration", PromptMaxBytes: 1024}).Handler())
	t.Cleanup(serverB.Close)

	first := submitPostgresGatewayJob(t, serverA.URL, "occupy-first")
	waitForMarkerCount(t, markerDir, 1)
	second := submitPostgresGatewayJob(t, serverB.URL, "occupy-second")
	waitForMarkerCount(t, markerDir, 2)
	if err := os.WriteFile(release, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	jobs := []domain.Job{first, second}
	const additionalJobs = 18
	created := make(chan domain.Job, additionalJobs)
	errorsCh := make(chan error, additionalJobs)
	var submitters sync.WaitGroup
	for index := 0; index < additionalJobs; index++ {
		submitters.Add(1)
		go func(index int) {
			defer submitters.Done()
			baseURL := serverA.URL
			if index%2 == 1 {
				baseURL = serverB.URL
			}
			job, submitErr := submitPostgresGatewayJobResult(baseURL, fmt.Sprintf("parallel-%02d", index))
			if submitErr != nil {
				errorsCh <- submitErr
				return
			}
			created <- job
		}(index)
	}
	submitters.Wait()
	close(created)
	close(errorsCh)
	for submitErr := range errorsCh {
		t.Error(submitErr)
	}
	for job := range created {
		jobs = append(jobs, job)
	}
	if len(jobs) != 20 {
		t.Fatalf("accepted %d jobs, want 20", len(jobs))
	}

	replicas := make(map[string]bool)
	for index, submitted := range jobs {
		readURL := serverB.URL
		if index%2 == 1 {
			readURL = serverA.URL
		}
		completed := waitForPostgresGatewayJob(t, readURL, submitted.ID)
		if completed.Status != domain.StatusSucceeded || completed.EventCount != 3 {
			t.Fatalf("job %s status=%s events=%d", completed.ID, completed.Status, completed.EventCount)
		}
		switch {
		case strings.HasPrefix(completed.Result, "replica-a completed:"):
			replicas["a"] = true
		case strings.HasPrefix(completed.Result, "replica-b completed:"):
			replicas["b"] = true
		default:
			t.Fatalf("job %s has unexpected result %q", completed.ID, completed.Result)
		}
	}
	if !replicas["a"] || !replicas["b"] {
		t.Fatalf("worker execution replicas = %v, want both a and b", replicas)
	}

	createdResponse := createPostgresGatewayResponse(t, serverA.URL, "shared-response")
	if createdResponse.Status != "completed" || len(createdResponse.Output) != 1 ||
		len(createdResponse.Output[0].Content) != 1 ||
		!strings.Contains(createdResponse.Output[0].Content[0].Text, "completed: shared-response") {
		t.Fatalf("shared response = %#v", createdResponse)
	}
	responseJob := waitForPostgresGatewayJob(t, serverB.URL, strings.TrimPrefix(createdResponse.ID, "resp_"))
	if responseJob.Status != domain.StatusSucceeded || responseJob.Prompt != "shared-response" || responseJob.EventCount != 3 {
		t.Fatalf("shared response job = %#v", responseJob)
	}
}

func newPostgresTestManager(t *testing.T, ctx context.Context, database *postgres.Runtime, root, label, bin string) *service.Manager {
	t.Helper()
	workspaces, err := service.NewAttemptWorkspaceRoot(filepath.Join(root, "replica-"+label))
	if err != nil {
		t.Fatal(err)
	}
	jobRunner := runner.New(runner.Options{
		Bin: bin, CodexHome: filepath.Join(root, "codex-home-"+label), AuthMode: "subscription",
		LineMaxBytes: 64 * 1024, ResultMaxBytes: 64 * 1024,
	})
	manager := service.NewQueueManager(database.Store(), workspaces, jobRunner, service.Options{
		Workers: 1, QueueCapacity: 64, JobTimeout: 10 * time.Second, PromptMaxBytes: 1024,
		MaxEventsPerJob: 100, LeaseDuration: 3 * time.Second, HeartbeatPeriod: time.Second,
	})
	if err := manager.Start(ctx); err != nil {
		t.Fatalf("start manager %s: %v", label, err)
	}
	return manager
}

func writeBlockingFakeCodex(t *testing.T, root, markerDir, release, label string) string {
	t.Helper()
	bin := filepath.Join(root, "fake-codex-"+label)
	script := fmt.Sprintf(`#!/bin/sh
set -eu
prompt=$(cat)
out=""
while [ "$#" -gt 0 ]; do
  if [ "$1" = "--output-last-message" ]; then shift; out="$1"; fi
  shift
done
: > %s/%s
while [ ! -e %s ]; do sleep 0.01; done
printf '{"type":"thread.started","replica":"%s"}\n'
printf '{"type":"item.completed","replica":"%s"}\n'
printf 'replica-%s completed: %%s' "$prompt" > "$out"
`, shellQuote(markerDir), label, shellQuote(release), label, label, label)
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return bin
}

func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\\''") + "'"
}

func waitForMarkerCount(t *testing.T, markerDir string, wanted int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		entries, err := os.ReadDir(markerDir)
		if err == nil && len(entries) >= wanted {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	entries, _ := os.ReadDir(markerDir)
	t.Fatalf("fake Codex marker count=%d, want %d", len(entries), wanted)
}

func submitPostgresGatewayJob(t *testing.T, baseURL, prompt string) domain.Job {
	t.Helper()
	job, err := submitPostgresGatewayJobResult(baseURL, prompt)
	if err != nil {
		t.Fatal(err)
	}
	return job
}

func submitPostgresGatewayJobResult(baseURL, prompt string) (domain.Job, error) {
	payload, _ := json.Marshal(map[string]string{"prompt": prompt})
	request, err := http.NewRequest(http.MethodPost, baseURL+"/v1/jobs", strings.NewReader(string(payload)))
	if err != nil {
		return domain.Job{}, err
	}
	request.Header.Set("Authorization", "Bearer integration")
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return domain.Job{}, err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		return domain.Job{}, err
	}
	if response.StatusCode != http.StatusAccepted {
		return domain.Job{}, fmt.Errorf("submit status=%d body=%s", response.StatusCode, body)
	}
	var job domain.Job
	if err := json.Unmarshal(body, &job); err != nil {
		return domain.Job{}, err
	}
	return job, nil
}

func waitForPostgresGatewayJob(t *testing.T, baseURL, id string) domain.Job {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		request, err := http.NewRequest(http.MethodGet, baseURL+"/v1/jobs/"+id, nil)
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer integration")
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		var job domain.Job
		decodeErr := json.NewDecoder(response.Body).Decode(&job)
		_ = response.Body.Close()
		if response.StatusCode != http.StatusOK || decodeErr != nil {
			t.Fatalf("get job %s status=%d decode=%v", id, response.StatusCode, decodeErr)
		}
		if job.Status.Terminal() {
			return job
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("job %s did not reach a terminal state", id)
	return domain.Job{}
}

func createPostgresGatewayResponse(t *testing.T, baseURL, input string) struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Output []struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
	} `json:"output"`
} {
	t.Helper()
	payload, _ := json.Marshal(map[string]string{"model": "test-model", "input": input})
	request, err := http.NewRequest(http.MethodPost, baseURL+"/v1/responses", strings.NewReader(string(payload)))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer integration")
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("create response status=%d body=%s", response.StatusCode, body)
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
	if err := json.NewDecoder(response.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	return created
}
