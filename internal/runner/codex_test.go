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

func TestCodexRunInvokesJSONEphemeralMode(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test uses a POSIX fake executable")
	}
	temp := t.TempDir()
	bin := filepath.Join(temp, "fake-codex")
	script := `#!/bin/sh
prompt=$(cat)
out=""
args=""
while [ "$#" -gt 0 ]; do
  args="$args|$1"
  if [ "$1" = "--output-last-message" ]; then
    shift
    out="$1"
    args="$args|$1"
  fi
  shift
done
printf '{"type":"thread.started"}\n'
printf 'not-json\n'
printf 'result:%s\nargs:%s\nhome:%s\ngateway:%s\napi:%s' "$prompt" "$args" "$CODEX_HOME" "$GATEWAY_API_TOKEN" "$OPENAI_API_KEY" > "$out"
`
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(temp, "codex-home")
	t.Setenv("OPENAI_API_KEY", "must-not-reach-subscription-runner")
	t.Setenv("GATEWAY_API_TOKEN", "must-never-reach-codex-runner")
	codex := New(Options{
		Bin: bin, CodexHome: home, DefaultModel: "test-model", AuthMode: "subscription", LineMaxBytes: 64 * 1024,
	})
	var events []json.RawMessage
	result, err := codex.Run(context.Background(), domain.Job{
		Prompt: "hello", Sandbox: "workspace-write",
	}, filepath.Join(temp, "job", "worktree"), func(event json.RawMessage) error {
		events = append(events, append(json.RawMessage(nil), event...))
		return nil
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(events) != 2 || !json.Valid(events[0]) || !json.Valid(events[1]) {
		t.Fatalf("events = %q", events)
	}
	for _, expected := range []string{
		"result:hello", "|--ephemeral", "|--json", "|--sandbox|workspace-write",
		"|--model|test-model", "home:" + home,
	} {
		if !strings.Contains(result, expected) {
			t.Errorf("result missing %q: %s", expected, result)
		}
	}
	if strings.Contains(result, "must-not-reach") || strings.Contains(result, "must-never-reach") {
		t.Fatalf("result contains a service secret: %s", result)
	}
}

func TestCodexEnvironmentAllowlist(t *testing.T) {
	current := []string{
		"PATH=/custom/bin",
		"LANG=en_US.UTF-8",
		"HTTPS_PROXY=http://proxy.test",
		"OPENAI_API_KEY=test-api-value",
		"GATEWAY_API_TOKEN=must-not-pass",
		"UNRELATED=value",
		"HOME=/wrong-home",
		"CODEX_HOME=/wrong-codex-home",
	}

	api := strings.Join(codexEnvironment(current, "/state/codex", "api"), "|")
	for _, expected := range []string{
		"HOME=/state/codex", "CODEX_HOME=/state/codex", "PATH=/custom/bin",
		"LANG=en_US.UTF-8", "HTTPS_PROXY=http://proxy.test", "OPENAI_API_KEY=test-api-value",
	} {
		if !strings.Contains(api, expected) {
			t.Errorf("API environment missing %q: %s", expected, api)
		}
	}
	for _, forbidden := range []string{"GATEWAY_API_TOKEN", "UNRELATED", "/wrong-home", "/wrong-codex-home"} {
		if strings.Contains(api, forbidden) {
			t.Errorf("API environment contains %q: %s", forbidden, api)
		}
	}

	subscription := strings.Join(codexEnvironment(current, "/state/codex", "subscription"), "|")
	if strings.Contains(subscription, "OPENAI_API_KEY") {
		t.Fatalf("subscription environment contains OPENAI_API_KEY: %s", subscription)
	}
}

func TestCodexRunCancelsProcessGroup(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test uses POSIX process groups")
	}
	temp := t.TempDir()
	bin := filepath.Join(temp, "slow-codex")
	script := "#!/bin/sh\ncat >/dev/null\ntrap 'exit 0' TERM\nsleep 30\n"
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	codex := New(Options{Bin: bin, CodexHome: temp, LineMaxBytes: 4096})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	_, err := codex.Run(ctx, domain.Job{Prompt: "wait", Sandbox: "read-only"},
		filepath.Join(temp, "job", "worktree"), func(json.RawMessage) error { return nil })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Run() error = %v, want deadline exceeded", err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("cancellation took %s", elapsed)
	}
}
