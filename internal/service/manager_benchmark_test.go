package service

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
	"github.com/zfusx/hecaton/internal/store"
)

type benchmarkRunner struct {
	events int
}

func (r benchmarkRunner) Run(
	_ context.Context,
	_ domain.Job,
	_ string,
	emit func(json.RawMessage) error,
) (string, error) {
	for index := 0; index < r.events; index++ {
		if err := emit(json.RawMessage(`{"type":"benchmark"}`)); err != nil {
			return "", err
		}
	}
	return "ok", nil
}

func (benchmarkRunner) Ready() error { return nil }

func BenchmarkManagerFakeRunner(b *testing.B) {
	for _, eventsPerJob := range []int{0, 8} {
		for _, workers := range []int{1, 4, 8, 16} {
			name := fmt.Sprintf("events=%d/workers=%d", eventsPerJob, workers)
			b.Run(name, func(b *testing.B) {
				jobStore, err := store.Open(b.TempDir())
				if err != nil {
					b.Fatal(err)
				}
				queueCapacity := b.N + workers + 1
				manager := NewManager(jobStore, benchmarkRunner{events: eventsPerJob}, Options{
					Workers:         workers,
					QueueCapacity:   queueCapacity,
					JobTimeout:      30 * time.Second,
					PromptMaxBytes:  1024,
					MaxEventsPerJob: uint64(eventsPerJob + 1),
				})
				if err := manager.Start(context.Background()); err != nil {
					b.Fatal(err)
				}
				defer manager.Stop()

				b.ReportAllocs()
				started := time.Now()
				b.ResetTimer()
				for index := 0; index < b.N; index++ {
					if _, _, err := manager.Submit(domain.SubmitRequest{Prompt: "benchmark"}); err != nil {
						b.Fatal(err)
					}
				}
				deadline := time.Now().Add(60 * time.Second)
				for {
					counters := manager.Counters()
					if counters.Succeeded >= uint64(b.N) && counters.Running == 0 && counters.QueueDepth == 0 {
						break
					}
					if time.Now().After(deadline) {
						b.Fatalf("completed %d of %d jobs", counters.Succeeded, b.N)
					}
					runtime.Gosched()
				}
				elapsed := time.Since(started)
				b.StopTimer()

				counters := manager.Counters()
				if counters.Failed != 0 || counters.Canceled != 0 || counters.Running != 0 || counters.QueueDepth != 0 {
					b.Fatalf("unexpected final counters: %#v", counters)
				}
				jobsPerSecond := float64(b.N) / elapsed.Seconds()
				b.ReportMetric(jobsPerSecond, "jobs/s")
				b.ReportMetric(jobsPerSecond*float64(eventsPerJob+1), "persisted-events/s")
			})
		}
	}
}
