package reliability

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestHarnessSmallDeterministicRun(t *testing.T) {
	profile := Profile{
		Name:                "test",
		BaselineJobs:        12,
		BaselineClients:     []int{1, 4},
		OverloadAttempts:    24,
		OverloadClients:     8,
		OverloadWorkers:     2,
		OverloadQueue:       4,
		EventJobs:           4,
		EventsPerJob:        5,
		SSEReconnects:       8,
		IdempotencyAttempts: 16,
		CancelJobs:          12,
		RestartJobs:         8,
		SoakDuration:        100 * time.Millisecond,
		SoakBatch:           4,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	report, err := Run(ctx, profile, filepath.Join(t.TempDir(), "evidence"))
	if err != nil {
		t.Fatal(err)
	}
	if !report.Passed {
		t.Fatalf("small validation failed: %+v", report.Phases)
	}
	if report.CertificateEligible {
		t.Fatal("a small deterministic run must not issue Certificate A")
	}
}

func TestValidateProfileRejectsEmptyProfile(t *testing.T) {
	if err := validateProfile(Profile{}); err == nil {
		t.Fatal("expected empty profile to be rejected")
	}
}
