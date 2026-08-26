package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/zfusx/hecaton/internal/capacity"
	"github.com/zfusx/hecaton/internal/config"
	"github.com/zfusx/hecaton/internal/httpapi"
	"github.com/zfusx/hecaton/internal/responses"
	"github.com/zfusx/hecaton/internal/runner"
	"github.com/zfusx/hecaton/internal/service"
	"github.com/zfusx/hecaton/internal/store"
	postgresstore "github.com/zfusx/hecaton/internal/store/postgres"
)

func main() {
	logger := log.New(os.Stderr, "codex-gateway ", log.LstdFlags|log.LUTC|log.Lmsgprefix)
	cfg, err := config.Load()
	if err != nil {
		logger.Fatalf("configuration: %v", err)
	}
	selection, err := postgresstore.ParseRuntimeEnvironment(os.LookupEnv)
	if err != nil {
		logger.Fatalf("storage configuration: %v", err)
	}
	responsesUpstream, err := buildResponsesUpstream(cfg)
	if err != nil {
		logger.Fatalf("Responses configuration: %v", err)
	}
	if responsesUpstream != nil {
		defer responsesUpstream.CloseIdleConnections()
	}
	runnerOptions := runner.Options{
		Bin:            cfg.CodexBin,
		CodexHome:      cfg.CodexHome,
		DefaultModel:   cfg.CodexModel,
		AuthMode:       cfg.CodexAuthMode,
		LineMaxBytes:   cfg.EventLineMaxBytes,
		ResultMaxBytes: cfg.ResultMaxBytes,
	}
	var jobRunner service.Runner
	switch cfg.CodexRunner {
	case "exec":
		jobRunner = runner.New(runnerOptions)
	case "app-server":
		jobRunner = runner.NewAppServer(runnerOptions)
	default:
		logger.Fatalf("unsupported Codex runner")
	}
	managerOptions := service.Options{
		Workers:         cfg.WorkerConcurrency,
		QueueCapacity:   cfg.QueueCapacity,
		JobTimeout:      cfg.JobTimeout,
		PromptMaxBytes:  cfg.PromptMaxBytes,
		MaxEventsPerJob: cfg.MaxEventsPerJob,
		JobTemplateDir:  cfg.JobTemplateDir,
	}
	root, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	var manager *service.Manager
	var databaseRuntime *postgresstore.Runtime
	switch selection.Backend {
	case postgresstore.BackendFile:
		jobStore, openErr := store.Open(cfg.DataDir)
		if openErr != nil {
			logger.Fatalf("data store: %v", openErr)
		}
		manager = service.NewManager(jobStore, jobRunner, managerOptions)
	case postgresstore.BackendPostgres:
		workspaces, workspaceErr := service.NewAttemptWorkspaceRoot(cfg.DataDir)
		if workspaceErr != nil {
			logger.Fatalf("workspace configuration: %v", workspaceErr)
		}
		databaseRuntime, err = postgresstore.OpenRuntime(root, selection.Postgres)
		if err != nil {
			logger.Fatalf("PostgreSQL storage: %v", err)
		}
		manager = service.NewQueueManager(databaseRuntime.Store(), workspaces, jobRunner, managerOptions)
	default:
		logger.Fatalf("unsupported storage backend")
	}
	if err := manager.Start(root); err != nil {
		if databaseRuntime != nil {
			_ = databaseRuntime.Close()
		}
		logger.Fatalf("start workers: %v", err)
	}

	api := httpapi.New(manager, httpapi.Options{
		GatewayToken:      cfg.GatewayToken,
		PromptMaxBytes:    cfg.PromptMaxBytes,
		ResponsesUpstream: responsesUpstream,
		Capacity: capacity.Input{
			WorkerSlots:         cfg.WorkerConcurrency,
			AvgJobSeconds:       cfg.AvgJobSeconds,
			AvgModelCallsPerJob: cfg.AvgModelCallsPerJob,
			AvgTokensPerJob:     cfg.AvgTokensPerJob,
			OpenAIRPM:           cfg.OpenAIRPM,
			OpenAITPM:           cfg.OpenAITPM,
			TargetJobsPerMinute: cfg.TargetJobsPerMinute,
		},
		Logger: logger,
	})
	httpServer := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           api.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    32 * 1024,
		BaseContext: func(net.Listener) context.Context {
			return root
		},
	}
	serverErr := make(chan error, 1)
	go func() {
		logger.Printf("listening on %s with %d workers and %s runner", cfg.ListenAddr, cfg.WorkerConcurrency, cfg.CodexRunner)
		serverErr <- httpServer.ListenAndServe()
	}()

	select {
	case <-root.Done():
	case err := <-serverErr:
		if !errors.Is(err, http.ErrServerClosed) {
			logger.Printf("HTTP server failed: %v", err)
		}
		stopSignals()
	}
	api.BeginShutdown()
	shutdown, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := httpServer.Shutdown(shutdown); err != nil {
		logger.Printf("HTTP shutdown: %v", err)
	}
	manager.Stop()
	if databaseRuntime != nil {
		if err := databaseRuntime.Close(); err != nil {
			logger.Printf("PostgreSQL shutdown failed")
		}
	}
}

func buildResponsesUpstream(cfg config.Config) (responses.Upstream, error) {
	if cfg.ResponsesMode == config.ResponsesModeDurable {
		return nil, nil
	}
	if cfg.ResponsesMode != config.ResponsesModeHybrid {
		return nil, errors.New("unsupported Responses mode")
	}
	if cfg.PromptMaxBytes > math.MaxInt64-8192 {
		return nil, errors.New("direct Responses request bound is invalid")
	}
	credential, err := responses.LoadCredential(cfg.ResponsesCredentialFile)
	if err != nil {
		return nil, fmt.Errorf("load direct Responses credential: %w", err)
	}
	options := responses.DefaultClientOptions()
	options.MaxInflight = cfg.ResponsesMaxInflight
	options.RequestTimeout = cfg.ResponsesRequestTimeout
	options.MaxRequestBytes = cfg.PromptMaxBytes + 8192
	options.MaxResponseBytes = cfg.ResultMaxBytes
	options.MaxEventBytes = int64(cfg.EventLineMaxBytes)
	client, err := responses.NewClient(credential, options)
	if err != nil {
		return nil, fmt.Errorf("construct direct Responses client: %w", err)
	}
	return client, nil
}
