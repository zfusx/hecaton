package config

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	ResponsesModeDurable = "durable"
	ResponsesModeHybrid  = "hybrid"
)

type Config struct {
	ListenAddr              string
	GatewayToken            string
	AllowInsecure           bool
	DataDir                 string
	WorkerConcurrency       int
	QueueCapacity           int
	JobTimeout              time.Duration
	ShutdownTimeout         time.Duration
	PromptMaxBytes          int64
	EventLineMaxBytes       int
	ResultMaxBytes          int64
	MaxEventsPerJob         uint64
	CodexBin                string
	CodexRunner             string
	CodexModel              string
	CodexAuthMode           string
	CodexHome               string
	JobTemplateDir          string
	ResponsesMode           string
	ResponsesCredentialFile string
	ResponsesMaxInflight    int
	ResponsesRequestTimeout time.Duration
	OpenAIRPM               float64
	OpenAITPM               float64
	AvgJobSeconds           float64
	AvgModelCallsPerJob     float64
	AvgTokensPerJob         float64
	TargetJobsPerMinute     float64
}

func Load() (Config, error) {
	cfg := Config{
		ListenAddr:              env("LISTEN_ADDR", "127.0.0.1:8080"),
		GatewayToken:            os.Getenv("GATEWAY_API_TOKEN"),
		DataDir:                 env("DATA_DIR", "./var"),
		WorkerConcurrency:       4,
		QueueCapacity:           256,
		JobTimeout:              30 * time.Minute,
		ShutdownTimeout:         20 * time.Second,
		PromptMaxBytes:          262144,
		EventLineMaxBytes:       1048576,
		ResultMaxBytes:          4194304,
		MaxEventsPerJob:         10000,
		CodexBin:                env("CODEX_BIN", "codex"),
		CodexRunner:             env("CODEX_RUNNER", "exec"),
		CodexModel:              os.Getenv("CODEX_MODEL"),
		CodexAuthMode:           env("CODEX_AUTH_MODE", "subscription"),
		CodexHome:               os.Getenv("CODEX_HOME"),
		JobTemplateDir:          os.Getenv("JOB_TEMPLATE_DIR"),
		ResponsesMode:           env("RESPONSES_MODE", ResponsesModeDurable),
		ResponsesMaxInflight:    200,
		ResponsesRequestTimeout: 15 * time.Minute,
		AvgJobSeconds:           180,
		AvgModelCallsPerJob:     6,
		AvgTokensPerJob:         40000,
	}

	var err error
	if cfg.AllowInsecure, err = boolEnv("ALLOW_INSECURE_LOOPBACK", false); err != nil {
		return Config{}, err
	}
	if cfg.WorkerConcurrency, err = intEnv("WORKER_CONCURRENCY", cfg.WorkerConcurrency); err != nil {
		return Config{}, err
	}
	if cfg.QueueCapacity, err = intEnv("QUEUE_CAPACITY", cfg.QueueCapacity); err != nil {
		return Config{}, err
	}
	if cfg.JobTimeout, err = durationEnv("JOB_TIMEOUT", cfg.JobTimeout); err != nil {
		return Config{}, err
	}
	if cfg.ShutdownTimeout, err = durationEnv("SHUTDOWN_TIMEOUT", cfg.ShutdownTimeout); err != nil {
		return Config{}, err
	}
	if cfg.PromptMaxBytes, err = int64Env("PROMPT_MAX_BYTES", cfg.PromptMaxBytes); err != nil {
		return Config{}, err
	}
	if cfg.EventLineMaxBytes, err = intEnv("EVENT_LINE_MAX_BYTES", cfg.EventLineMaxBytes); err != nil {
		return Config{}, err
	}
	if cfg.ResultMaxBytes, err = int64Env("RESULT_MAX_BYTES", cfg.ResultMaxBytes); err != nil {
		return Config{}, err
	}
	if cfg.MaxEventsPerJob, err = uint64Env("MAX_EVENTS_PER_JOB", cfg.MaxEventsPerJob); err != nil {
		return Config{}, err
	}
	if cfg.ResponsesMode == ResponsesModeHybrid {
		cfg.ResponsesCredentialFile = os.Getenv("RESPONSES_OPENAI_API_KEY_FILE")
		if cfg.ResponsesMaxInflight, err = intEnv("RESPONSES_MAX_INFLIGHT", cfg.ResponsesMaxInflight); err != nil {
			return Config{}, err
		}
		if cfg.ResponsesRequestTimeout, err = durationEnv("RESPONSES_REQUEST_TIMEOUT", cfg.ResponsesRequestTimeout); err != nil {
			return Config{}, err
		}
	}
	if cfg.OpenAIRPM, err = floatEnv("OPENAI_RPM", 0); err != nil {
		return Config{}, err
	}
	if cfg.OpenAITPM, err = floatEnv("OPENAI_TPM", 0); err != nil {
		return Config{}, err
	}
	if cfg.AvgJobSeconds, err = floatEnv("AVG_JOB_SECONDS", cfg.AvgJobSeconds); err != nil {
		return Config{}, err
	}
	if cfg.AvgModelCallsPerJob, err = floatEnv("AVG_MODEL_CALLS_PER_JOB", cfg.AvgModelCallsPerJob); err != nil {
		return Config{}, err
	}
	if cfg.AvgTokensPerJob, err = floatEnv("AVG_TOKENS_PER_JOB", cfg.AvgTokensPerJob); err != nil {
		return Config{}, err
	}
	if cfg.TargetJobsPerMinute, err = floatEnv("TARGET_JOBS_PER_MINUTE", 0); err != nil {
		return Config{}, err
	}
	if err := cfg.normalizePaths(); err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c *Config) normalizePaths() error {
	var err error
	c.DataDir, err = filepath.Abs(c.DataDir)
	if err != nil {
		return fmt.Errorf("resolve DATA_DIR: %w", err)
	}
	if c.CodexHome == "" {
		home, homeErr := os.UserHomeDir()
		if homeErr != nil {
			return fmt.Errorf("resolve CODEX_HOME: %w", homeErr)
		}
		c.CodexHome = filepath.Join(home, ".codex")
	} else if c.CodexHome, err = filepath.Abs(c.CodexHome); err != nil {
		return fmt.Errorf("resolve CODEX_HOME: %w", err)
	}
	if c.JobTemplateDir != "" {
		c.JobTemplateDir, err = filepath.Abs(c.JobTemplateDir)
		if err != nil {
			return fmt.Errorf("resolve JOB_TEMPLATE_DIR: %w", err)
		}
	}
	return nil
}

func (c Config) Validate() error {
	if c.WorkerConcurrency < 1 || c.WorkerConcurrency > 1024 {
		return errors.New("WORKER_CONCURRENCY must be between 1 and 1024")
	}
	if c.QueueCapacity < 1 || c.QueueCapacity > 1_000_000 {
		return errors.New("QUEUE_CAPACITY must be between 1 and 1000000")
	}
	if c.JobTimeout <= 0 || c.ShutdownTimeout <= 0 {
		return errors.New("JOB_TIMEOUT and SHUTDOWN_TIMEOUT must be positive")
	}
	if c.PromptMaxBytes < 1 || c.EventLineMaxBytes < 4096 || c.ResultMaxBytes < 1 || c.MaxEventsPerJob < 1 {
		return errors.New("prompt and event size limits are invalid")
	}
	if c.AvgJobSeconds <= 0 || c.AvgModelCallsPerJob <= 0 || c.AvgTokensPerJob <= 0 {
		return errors.New("capacity averages must be positive")
	}
	if c.OpenAIRPM < 0 || c.OpenAITPM < 0 || c.TargetJobsPerMinute < 0 {
		return errors.New("capacity quota and target values cannot be negative")
	}
	if c.CodexAuthMode != "api" && c.CodexAuthMode != "subscription" {
		return errors.New("CODEX_AUTH_MODE must be api or subscription")
	}
	if c.CodexRunner != "exec" && c.CodexRunner != "app-server" {
		return errors.New("CODEX_RUNNER must be exec or app-server")
	}
	if c.ResponsesMode != ResponsesModeDurable && c.ResponsesMode != ResponsesModeHybrid {
		return errors.New("RESPONSES_MODE must be durable or hybrid")
	}
	if c.ResponsesMode == ResponsesModeHybrid {
		if c.ResponsesCredentialFile == "" || !filepath.IsAbs(c.ResponsesCredentialFile) {
			return errors.New("RESPONSES_OPENAI_API_KEY_FILE must be an absolute path in hybrid mode")
		}
		if c.ResponsesMaxInflight < 1 || c.ResponsesMaxInflight > 1024 {
			return errors.New("RESPONSES_MAX_INFLIGHT must be between 1 and 1024")
		}
		if c.ResponsesRequestTimeout < time.Second || c.ResponsesRequestTimeout > 30*time.Minute {
			return errors.New("RESPONSES_REQUEST_TIMEOUT must be between 1s and 30m")
		}
	}
	if c.CodexAuthMode == "api" && os.Getenv("OPENAI_API_KEY") == "" {
		return errors.New("OPENAI_API_KEY is required when CODEX_AUTH_MODE=api")
	}
	if c.JobTemplateDir != "" {
		info, err := os.Stat(c.JobTemplateDir)
		if err != nil || !info.IsDir() {
			return errors.New("JOB_TEMPLATE_DIR must be an existing directory")
		}
	}
	if c.GatewayToken == "" {
		if !c.AllowInsecure {
			return errors.New("GATEWAY_API_TOKEN is required")
		}
		host, _, err := net.SplitHostPort(c.ListenAddr)
		if err != nil || !isLoopback(host) {
			return errors.New("insecure mode is allowed only on a loopback listen address")
		}
	}
	return nil
}

func isLoopback(host string) bool {
	host = strings.Trim(host, "[]")
	return host == "localhost" || net.ParseIP(host) != nil && net.ParseIP(host).IsLoopback()
}

func env(name, fallback string) string {
	if value, ok := os.LookupEnv(name); ok {
		return value
	}
	return fallback
}

func boolEnv(name string, fallback bool) (bool, error) {
	value, ok := os.LookupEnv(name)
	if !ok {
		return fallback, nil
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("parse %s: %w", name, err)
	}
	return parsed, nil
}

func intEnv(name string, fallback int) (int, error) {
	value, ok := os.LookupEnv(name)
	if !ok {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", name, err)
	}
	return parsed, nil
}

func int64Env(name string, fallback int64) (int64, error) {
	value, ok := os.LookupEnv(name)
	if !ok {
		return fallback, nil
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", name, err)
	}
	return parsed, nil
}

func uint64Env(name string, fallback uint64) (uint64, error) {
	value, ok := os.LookupEnv(name)
	if !ok {
		return fallback, nil
	}
	parsed, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", name, err)
	}
	return parsed, nil
}

func floatEnv(name string, fallback float64) (float64, error) {
	value, ok := os.LookupEnv(name)
	if !ok {
		return fallback, nil
	}
	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", name, err)
	}
	return parsed, nil
}

func durationEnv(name string, fallback time.Duration) (time.Duration, error) {
	value, ok := os.LookupEnv(name)
	if !ok {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", name, err)
	}
	return parsed, nil
}
