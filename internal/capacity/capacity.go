package capacity

import "math"

type Input struct {
	WorkerSlots         int     `json:"worker_slots"`
	AvgJobSeconds       float64 `json:"avg_job_seconds"`
	AvgModelCallsPerJob float64 `json:"avg_model_calls_per_job"`
	AvgTokensPerJob     float64 `json:"avg_tokens_per_job"`
	OpenAIRPM           float64 `json:"openai_rpm"`
	OpenAITPM           float64 `json:"openai_tpm"`
	TargetJobsPerMinute float64 `json:"target_jobs_per_minute"`
}

type Estimate struct {
	WorkerSlots                int     `json:"worker_slots"`
	WorkerJobsPerMinute        float64 `json:"worker_jobs_per_minute"`
	RPMJobsPerMinute           float64 `json:"rpm_jobs_per_minute"`
	TPMJobsPerMinute           float64 `json:"tpm_jobs_per_minute"`
	EffectiveJobsPerMinute     float64 `json:"effective_jobs_per_minute"`
	Bottleneck                 string  `json:"bottleneck"`
	RequiredActiveJobsAtTarget int     `json:"required_active_jobs_at_target"`
	TargetJobsPerMinute        float64 `json:"target_jobs_per_minute"`
	QuotaKnown                 bool    `json:"quota_known"`
}

func Calculate(in Input) Estimate {
	worker := float64(in.WorkerSlots) * 60 / in.AvgJobSeconds
	rpm := unknownLimit(in.OpenAIRPM, in.AvgModelCallsPerJob)
	tpm := unknownLimit(in.OpenAITPM, in.AvgTokensPerJob)
	effective, bottleneck := worker, "workers"
	if rpm > 0 && rpm < effective {
		effective, bottleneck = rpm, "requests_per_minute"
	}
	if tpm > 0 && tpm < effective {
		effective, bottleneck = tpm, "tokens_per_minute"
	}
	required := int(math.Ceil(in.TargetJobsPerMinute * in.AvgJobSeconds / 60))
	return Estimate{
		WorkerSlots:                in.WorkerSlots,
		WorkerJobsPerMinute:        round(worker),
		RPMJobsPerMinute:           round(rpm),
		TPMJobsPerMinute:           round(tpm),
		EffectiveJobsPerMinute:     round(effective),
		Bottleneck:                 bottleneck,
		RequiredActiveJobsAtTarget: required,
		TargetJobsPerMinute:        in.TargetJobsPerMinute,
		QuotaKnown:                 rpm > 0 && tpm > 0,
	}
}

func unknownLimit(quota, perJob float64) float64 {
	if quota <= 0 || perJob <= 0 {
		return 0
	}
	return quota / perJob
}

func round(value float64) float64 {
	return math.Round(value*100) / 100
}
