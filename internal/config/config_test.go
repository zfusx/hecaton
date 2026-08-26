package config

import (
	"os"
	"strings"
	"testing"
	"time"
)

func validConfig() Config {
	return Config{
		ListenAddr:          "127.0.0.1:8080",
		AllowInsecure:       true,
		WorkerConcurrency:   1,
		QueueCapacity:       1,
		JobTimeout:          time.Minute,
		ShutdownTimeout:     time.Second,
		PromptMaxBytes:      1,
		EventLineMaxBytes:   4096,
		ResultMaxBytes:      1,
		MaxEventsPerJob:     1,
		CodexRunner:         "exec",
		CodexAuthMode:       "subscription",
		ResponsesMode:       ResponsesModeDurable,
		AvgJobSeconds:       1,
		AvgModelCallsPerJob: 1,
		AvgTokensPerJob:     1,
	}
}

func TestValidateRequiresTokenOutsideLoopback(t *testing.T) {
	cfg := validConfig()
	cfg.ListenAddr = "0.0.0.0:8080"
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "loopback") {
		t.Fatalf("Validate() error = %v", err)
	}
	cfg.GatewayToken = "configured"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() with token error = %v", err)
	}
}

func TestValidateAPIAuthRequiresAPIKey(t *testing.T) {
	t.Setenv("OPENAI_API_KEY", "")
	cfg := validConfig()
	cfg.CodexAuthMode = "api"
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "OPENAI_API_KEY") {
		t.Fatalf("Validate() error = %v", err)
	}
	t.Setenv("OPENAI_API_KEY", "test-only")
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() with API key error = %v", err)
	}
}

func TestValidateRunnerSelection(t *testing.T) {
	cfg := validConfig()
	for _, selected := range []string{"exec", "app-server"} {
		cfg.CodexRunner = selected
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate() with CODEX_RUNNER=%s error = %v", selected, err)
		}
	}
	cfg.CodexRunner = "automatic"
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "CODEX_RUNNER") {
		t.Fatalf("Validate() error = %v", err)
	}
}

func TestRunnerDefaultsToExec(t *testing.T) {
	previous, existed := os.LookupEnv("CODEX_RUNNER")
	if err := os.Unsetenv("CODEX_RUNNER"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if existed {
			_ = os.Setenv("CODEX_RUNNER", previous)
		} else {
			_ = os.Unsetenv("CODEX_RUNNER")
		}
	})
	if got := env("CODEX_RUNNER", "exec"); got != "exec" {
		t.Fatalf("default CODEX_RUNNER = %q, want exec", got)
	}
}

func TestLoadRejectsMalformedEnvironment(t *testing.T) {
	t.Setenv("GATEWAY_API_TOKEN", "test-only")
	t.Setenv("WORKER_CONCURRENCY", "many")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "WORKER_CONCURRENCY") {
		t.Fatalf("Load() error = %v", err)
	}
}

func TestLoadResponsesDurableModeDoesNotReadDirectConfiguration(t *testing.T) {
	t.Setenv("GATEWAY_API_TOKEN", "test-only")
	t.Setenv("RESPONSES_MODE", ResponsesModeDurable)
	t.Setenv("RESPONSES_OPENAI_API_KEY_FILE", "relative/secret")
	t.Setenv("RESPONSES_MAX_INFLIGHT", "not-a-number")
	t.Setenv("RESPONSES_REQUEST_TIMEOUT", "not-a-duration")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.ResponsesCredentialFile != "" {
		t.Fatalf("ResponsesCredentialFile = %q, want empty", cfg.ResponsesCredentialFile)
	}
	if cfg.ResponsesMaxInflight != 200 || cfg.ResponsesRequestTimeout != 15*time.Minute {
		t.Fatalf("direct defaults = (%d, %s), want (200, 15m)",
			cfg.ResponsesMaxInflight, cfg.ResponsesRequestTimeout)
	}
}

func TestLoadResponsesHybridMode(t *testing.T) {
	t.Setenv("GATEWAY_API_TOKEN", "test-only")
	t.Setenv("RESPONSES_MODE", ResponsesModeHybrid)
	t.Setenv("RESPONSES_OPENAI_API_KEY_FILE", "/run/credentials/responses-key")
	t.Setenv("RESPONSES_MAX_INFLIGHT", "201")
	t.Setenv("RESPONSES_REQUEST_TIMEOUT", "2m")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.ResponsesCredentialFile != "/run/credentials/responses-key" {
		t.Fatalf("ResponsesCredentialFile = %q", cfg.ResponsesCredentialFile)
	}
	if cfg.ResponsesMaxInflight != 201 || cfg.ResponsesRequestTimeout != 2*time.Minute {
		t.Fatalf("direct settings = (%d, %s), want (201, 2m)",
			cfg.ResponsesMaxInflight, cfg.ResponsesRequestTimeout)
	}
}

func TestValidateResponsesConfiguration(t *testing.T) {
	tests := []struct {
		name       string
		configure  func(*Config)
		wantDetail string
	}{
		{
			name: "unknown mode",
			configure: func(cfg *Config) {
				cfg.ResponsesMode = "automatic"
			},
			wantDetail: "RESPONSES_MODE",
		},
		{
			name: "missing credential path",
			configure: func(cfg *Config) {
				cfg.ResponsesMode = ResponsesModeHybrid
			},
			wantDetail: "RESPONSES_OPENAI_API_KEY_FILE",
		},
		{
			name: "relative credential path",
			configure: func(cfg *Config) {
				cfg.ResponsesMode = ResponsesModeHybrid
				cfg.ResponsesCredentialFile = "relative/key"
			},
			wantDetail: "RESPONSES_OPENAI_API_KEY_FILE",
		},
		{
			name: "zero admission",
			configure: func(cfg *Config) {
				cfg.ResponsesMode = ResponsesModeHybrid
				cfg.ResponsesCredentialFile = "/run/credentials/key"
			},
			wantDetail: "RESPONSES_MAX_INFLIGHT",
		},
		{
			name: "short timeout",
			configure: func(cfg *Config) {
				cfg.ResponsesMode = ResponsesModeHybrid
				cfg.ResponsesCredentialFile = "/run/credentials/key"
				cfg.ResponsesMaxInflight = 1
				cfg.ResponsesRequestTimeout = time.Millisecond
			},
			wantDetail: "RESPONSES_REQUEST_TIMEOUT",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := validConfig()
			test.configure(&cfg)
			err := cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), test.wantDetail) {
				t.Fatalf("Validate() error = %v, want detail %q", err, test.wantDetail)
			}
		})
	}
}
