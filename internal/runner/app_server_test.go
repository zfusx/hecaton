package runner

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
)

func TestAppServerRunUsesEphemeralFailClosedProtocol(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test uses a POSIX fake executable")
	}
	temp := t.TempDir()
	bin := writeFakeAppServer(t, temp, `
trap 'exit 0' TERM
read_and_log
printf '{"id":0,"result":{"userAgent":"fake","platformFamily":"unix","platformOs":"linux","codexHome":"/fake"}}\n'
read_and_log
read_and_log
printf '{"method":"thread/started","params":{"thread":{"id":"thread-1"}}}\n'
printf '{"id":1,"result":{"thread":{"id":"thread-1"}}}\n'
read_and_log
printf '{"id":2,"result":{"turn":{"id":"turn-1","items":[],"status":"inProgress"}}}\n'
printf '{"method":"item/agentMessage/delta","params":{"threadId":"thread-1","turnId":"turn-1","itemId":"item-1","delta":"do"}}\n'
printf '{"method":"item/completed","params":{"threadId":"thread-1","turnId":"turn-1","completedAtMs":1,"item":{"id":"item-1","type":"agentMessage","text":"done"}}}\n'
printf '{"method":"turn/completed","params":{"threadId":"thread-1","turn":{"id":"turn-1","items":[{"id":"item-1","type":"agentMessage","text":"done"}],"status":"completed"}}}\n'
while :; do sleep 1; done
`)
	t.Setenv("OPENAI_API_KEY", "must-not-reach-subscription-runner")
	t.Setenv("GATEWAY_API_TOKEN", "must-never-reach-codex-runner")
	runner := NewAppServer(Options{
		Bin: bin, CodexHome: filepath.Join(temp, "codex-home"), DefaultModel: "test-model",
		AuthMode: "subscription", LineMaxBytes: 64 * 1024, ResultMaxBytes: 1024,
	})
	var events []json.RawMessage
	result, err := runner.Run(context.Background(), domain.Job{
		Prompt: "hello", Sandbox: "workspace-write",
	}, filepath.Join(temp, "job", "worktree"), func(event json.RawMessage) error {
		events = append(events, append(json.RawMessage(nil), event...))
		return nil
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if result != "done" {
		t.Fatalf("Run() result = %q, want done", result)
	}
	if len(events) != 4 {
		t.Fatalf("event count = %d, want 4", len(events))
	}

	requests, err := os.ReadFile(bin + ".requests")
	if err != nil {
		t.Fatal(err)
	}
	requestText := string(requests)
	for _, expected := range []string{
		`"method":"initialize"`, `"name":"hecaton"`, `"method":"initialized"`,
		`"method":"thread/start"`, `"approvalPolicy":"never"`, `"ephemeral":true`,
		`"sandbox":"workspace-write"`, `"model":"test-model"`,
		`"method":"turn/start"`, `"text":"hello"`,
	} {
		if !strings.Contains(requestText, expected) {
			t.Errorf("protocol requests missing %s: %s", expected, requestText)
		}
	}
	if strings.Contains(requestText, "must-not-reach") || strings.Contains(requestText, "must-never-reach") {
		t.Fatalf("protocol contains a service secret: %s", requestText)
	}
	args, err := os.ReadFile(bin + ".args")
	if err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{"app-server", "--strict-config", "--stdio"} {
		if !strings.Contains(string(args), expected) {
			t.Errorf("arguments missing %q: %s", expected, args)
		}
	}
}

func TestAppServerRunRejectsServerRequests(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test uses a POSIX fake executable")
	}
	temp := t.TempDir()
	bin := writeFakeAppServer(t, temp, `
trap 'exit 0' TERM
read_and_log
printf '{"id":0,"result":{}}\n'
read_and_log
read_and_log
printf '{"id":1,"result":{"thread":{"id":"thread-1"}}}\n'
read_and_log
printf '{"id":99,"method":"item/commandExecution/requestApproval","params":{}}\n'
while :; do sleep 1; done
`)
	runner := NewAppServer(Options{Bin: bin, CodexHome: temp, LineMaxBytes: 4096, ResultMaxBytes: 1024})
	_, err := runner.Run(context.Background(), domain.Job{Prompt: "hello", Sandbox: "read-only"},
		filepath.Join(temp, "worktree"), func(json.RawMessage) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "unsupported client method") {
		t.Fatalf("Run() error = %v", err)
	}
}

func TestAppServerRunEnforcesResultLimit(t *testing.T) {
	input := strings.Join([]string{
		`{"id":0,"result":{}}`,
		`{"id":1,"result":{"thread":{"id":"thread-1"}}}`,
		`{"id":2,"result":{"turn":{"id":"turn-1"}}}`,
		`{"method":"item/agentMessage/delta","params":{"delta":"12345"}}`,
		`{"method":"item/agentMessage/delta","params":{"delta":"67890"}}`,
	}, "\n")
	_, err := runAppServerProtocol(strings.NewReader(input), &strings.Builder{},
		appServerTurn{Prompt: "hello", Sandbox: "read-only", CWD: "/tmp/work"}, 4096, 8,
		func(json.RawMessage) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "size limit") {
		t.Fatalf("runAppServerProtocol() error = %v", err)
	}
}

func TestAppServerReadyChecksCapabilityOnceWithoutAPIKey(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test uses a POSIX fake executable")
	}
	temp := t.TempDir()
	bin := filepath.Join(temp, "fake-codex")
	script := `#!/bin/sh
printf '%s|%s\n' "$*" "$OPENAI_API_KEY" >> "$0.ready"
case "$*" in
  *app-server*--help*) exit 0 ;;
esac
exit 64
`
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("OPENAI_API_KEY", "must-not-reach-readiness")
	runner := NewAppServer(Options{Bin: bin, CodexHome: temp, AuthMode: "api"})
	if err := runner.Ready(); err != nil {
		t.Fatalf("Ready() error = %v", err)
	}
	if err := runner.Ready(); err != nil {
		t.Fatalf("second Ready() error = %v", err)
	}
	probes, err := os.ReadFile(bin + ".ready")
	if err != nil {
		t.Fatal(err)
	}
	if lines := strings.Count(strings.TrimSpace(string(probes)), "\n") + 1; lines != 1 {
		t.Fatalf("capability probe count = %d, want 1: %s", lines, probes)
	}
	if strings.Contains(string(probes), "must-not-reach") {
		t.Fatalf("readiness probe received API credential: %s", probes)
	}
}

func TestAppServerRunCancelsProcessGroup(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test uses POSIX process groups")
	}
	temp := t.TempDir()
	bin := writeFakeAppServer(t, temp, "read_and_log\nsleep 30\n")
	runner := NewAppServer(Options{Bin: bin, CodexHome: temp, LineMaxBytes: 4096, ResultMaxBytes: 1024})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	_, err := runner.Run(ctx, domain.Job{Prompt: "wait", Sandbox: "read-only"},
		filepath.Join(temp, "worktree"), func(json.RawMessage) error { return nil })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Run() error = %v, want deadline exceeded", err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("cancellation took %s", elapsed)
	}
}

func writeFakeAppServer(t *testing.T, dir, body string) string {
	t.Helper()
	bin := filepath.Join(dir, "fake-codex")
	script := `#!/bin/sh
printf '%s\n' "$*" > "$0.args"
case "$*" in
  *app-server*--help*) exit 0 ;;
esac
read_and_log() {
  IFS= read -r line
  printf '%s\n' "$line" >> "$0.requests"
}
` + body
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return bin
}
