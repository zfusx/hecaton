package capacity

import "testing"

func TestCalculateFindsWorkerBottleneck(t *testing.T) {
	estimate := Calculate(Input{
		WorkerSlots: 12, AvgJobSeconds: 180, AvgModelCallsPerJob: 6,
		AvgTokensPerJob: 40000, OpenAIRPM: 600, OpenAITPM: 4_000_000,
		TargetJobsPerMinute: 4,
	})
	if estimate.WorkerJobsPerMinute != 4 || estimate.EffectiveJobsPerMinute != 4 || estimate.Bottleneck != "workers" {
		t.Fatalf("Calculate() = %#v", estimate)
	}
	if estimate.RequiredActiveJobsAtTarget != 12 || !estimate.QuotaKnown {
		t.Fatalf("Calculate() = %#v", estimate)
	}
}

func TestCalculateTreatsMissingQuotaAsUnknown(t *testing.T) {
	estimate := Calculate(Input{
		WorkerSlots: 4, AvgJobSeconds: 120, AvgModelCallsPerJob: 4, AvgTokensPerJob: 1000,
	})
	if estimate.EffectiveJobsPerMinute != 2 || estimate.RPMJobsPerMinute != 0 || estimate.QuotaKnown {
		t.Fatalf("Calculate() = %#v", estimate)
	}
}
