package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/zfusx/hecaton/internal/reliability"
)

func main() {
	profileName := flag.String("profile", "exploratory", "validation profile: exploratory or certificate-a")
	outputRoot := flag.String("output-root", "artifacts/reliability", "directory in which to create immutable run evidence")
	soak := flag.Duration("soak", 0, "override the profile soak duration")
	flag.Parse()

	var profile reliability.Profile
	switch *profileName {
	case "exploratory":
		profile = reliability.ExploratoryProfile()
	case "certificate-a":
		profile = reliability.CertificateAProfile()
	default:
		fmt.Fprintf(os.Stderr, "unknown profile %q\n", *profileName)
		os.Exit(2)
	}
	if *soak > 0 {
		profile.SoakDuration = *soak
		if profile.Name == "certificate-a" && *soak < 2*time.Hour {
			profile.Name = "certificate-a-reduced-soak"
		}
	}
	runID := time.Now().UTC().Format("20060102T150405.000000000Z") + "-" + profile.Name
	outputDir, err := filepath.Abs(filepath.Join(*outputRoot, runID))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	report, err := reliability.Run(ctx, profile, outputDir)
	if encodeErr := json.NewEncoder(os.Stdout).Encode(map[string]any{
		"run_id": report.RunID, "passed": report.Passed, "certificate_eligible": report.CertificateEligible,
		"duration_ms": report.DurationMS, "evidence": outputDir,
	}); encodeErr != nil {
		fmt.Fprintln(os.Stderr, encodeErr)
		os.Exit(1)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if !report.Passed {
		os.Exit(3)
	}
}
