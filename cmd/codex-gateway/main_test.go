package main

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/zfusx/hecaton/internal/config"
)

func TestBuildResponsesUpstreamDurableReadsNoDirectCredential(t *testing.T) {
	t.Setenv("RESPONSES_OPENAI_API_KEY", "ambient-test-only")
	cfg := validResponsesConfig()
	cfg.ResponsesMode = config.ResponsesModeDurable
	cfg.ResponsesCredentialFile = "/does/not/exist"

	upstream, err := buildResponsesUpstream(cfg)
	if err != nil {
		t.Fatalf("buildResponsesUpstream() error = %v", err)
	}
	if upstream != nil {
		t.Fatal("durable mode constructed a direct upstream")
	}
}

func TestBuildResponsesUpstreamHybridUsesOwnerOnlyProjection(t *testing.T) {
	t.Setenv("RESPONSES_OPENAI_API_KEY", "")
	path := writeTestCredential(t, 0o400)
	cfg := validResponsesConfig()
	cfg.ResponsesMode = config.ResponsesModeHybrid
	cfg.ResponsesCredentialFile = path

	upstream, err := buildResponsesUpstream(cfg)
	if err != nil {
		t.Fatalf("buildResponsesUpstream() error = %v", err)
	}
	if upstream == nil {
		t.Fatal("hybrid mode did not construct a direct upstream")
	}
	upstream.CloseIdleConnections()
}

func TestBuildResponsesUpstreamHybridFailsClosedWithoutDisclosure(t *testing.T) {
	t.Setenv("RESPONSES_OPENAI_API_KEY", "")
	path := writeTestCredential(t, 0o644)
	cfg := validResponsesConfig()
	cfg.ResponsesMode = config.ResponsesModeHybrid
	cfg.ResponsesCredentialFile = path

	upstream, err := buildResponsesUpstream(cfg)
	if err == nil || upstream != nil {
		t.Fatalf("buildResponsesUpstream() = (%v, %v), want error", upstream, err)
	}
	if strings.Contains(err.Error(), path) || strings.Contains(err.Error(), "fake-projected-credential") {
		t.Fatalf("error disclosed credential metadata: %v", err)
	}
}

func validResponsesConfig() config.Config {
	return config.Config{
		ResponsesMode:           config.ResponsesModeDurable,
		ResponsesMaxInflight:    200,
		ResponsesRequestTimeout: 15 * time.Minute,
		PromptMaxBytes:          262144,
		ResultMaxBytes:          4194304,
		EventLineMaxBytes:       1048576,
	}
}

func writeTestCredential(t *testing.T, mode os.FileMode) string {
	t.Helper()
	path := t.TempDir() + "/responses-key"
	if err := os.WriteFile(path, []byte("fake-projected-credential\n"), mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	return path
}
