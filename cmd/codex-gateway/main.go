package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/zfusx/hecaton/internal/capacity"
	"github.com/zfusx/hecaton/internal/config"
	"github.com/zfusx/hecaton/internal/httpapi"
	"github.com/zfusx/hecaton/internal/runner"
	"github.com/zfusx/hecaton/internal/service"
	"github.com/zfusx/hecaton/internal/store"
)

func main() {
	logger := log.New(os.Stderr, "codex-gateway ", log.LstdFlags|log.LUTC|log.Lmsgprefix)
	cfg, err := config.Load()
	if err != nil {
		logger.Fatalf("configuration: %v", err)
	}
	jobStore, err := store.Open(cfg.DataDir)
	if err != nil {
		logger.Fatalf("data store: %v", err)
	}
	jobRunner := runner.New(runner.Options{
		Bin:            cfg.CodexBin,
		CodexHome:      cfg.CodexHome,
		DefaultModel:   cfg.CodexModel,
		AuthMode:       cfg.CodexAuthMode,
		LineMaxBytes:   cfg.EventLineMaxBytes,
		ResultMaxBytes: cfg.ResultMaxBytes,
	})
	manager := service.NewManager(jobStore, jobRunner, service.Options{
		Workers:         cfg.WorkerConcurrency,
		QueueCapacity:   cfg.QueueCapacity,
		JobTimeout:      cfg.JobTimeout,
		PromptMaxBytes:  cfg.PromptMaxBytes,
		MaxEventsPerJob: cfg.MaxEventsPerJob,
		JobTemplateDir:  cfg.JobTemplateDir,
	})
	root, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	if err := manager.Start(root); err != nil {
		logger.Fatalf("start workers: %v", err)
	}

	api := httpapi.New(manager, httpapi.Options{
		GatewayToken:   cfg.GatewayToken,
		PromptMaxBytes: cfg.PromptMaxBytes,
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
	}
	serverErr := make(chan error, 1)
	go func() {
		logger.Printf("listening on %s with %d workers", cfg.ListenAddr, cfg.WorkerConcurrency)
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
	shutdown, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := httpServer.Shutdown(shutdown); err != nil {
		logger.Printf("HTTP shutdown: %v", err)
	}
	manager.Stop()
}
