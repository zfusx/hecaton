package config

import (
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
		CodexAuthMode:       "subscription",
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

func TestLoadRejectsMalformedEnvironment(t *testing.T) {
	t.Setenv("GATEWAY_API_TOKEN", "test-only")
	t.Setenv("WORKER_CONCURRENCY", "many")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "WORKER_CONCURRENCY") {
		t.Fatalf("Load() error = %v", err)
	}
}
