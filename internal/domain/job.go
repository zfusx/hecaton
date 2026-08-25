package domain

import (
	"encoding/json"
	"time"
)

type Status string

const (
	StatusQueued    Status = "queued"
	StatusRunning   Status = "running"
	StatusSucceeded Status = "succeeded"
	StatusFailed    Status = "failed"
	StatusCanceled  Status = "canceled"
)

func (s Status) Terminal() bool {
	return s == StatusSucceeded || s == StatusFailed || s == StatusCanceled
}

type Job struct {
	ID             string     `json:"id"`
	Status         Status     `json:"status"`
	Prompt         string     `json:"prompt"`
	Model          string     `json:"model"`
	Sandbox        string     `json:"sandbox"`
	IdempotencyKey string     `json:"idempotency_key,omitempty"`
	RequestHash    string     `json:"-"`
	CreatedAt      time.Time  `json:"created_at"`
	StartedAt      *time.Time `json:"started_at"`
	FinishedAt     *time.Time `json:"finished_at"`
	Result         string     `json:"result"`
	Error          string     `json:"error"`
	EventCount     uint64     `json:"event_count"`
}

func (j Job) Clone() Job {
	return j
}

type Event struct {
	Seq   uint64          `json:"seq"`
	JobID string          `json:"job_id"`
	Type  string          `json:"type"`
	At    time.Time       `json:"at"`
	Data  json.RawMessage `json:"data"`
}

type SubmitRequest struct {
	Prompt         string `json:"prompt"`
	Model          string `json:"model,omitempty"`
	Sandbox        string `json:"sandbox,omitempty"`
	IdempotencyKey string `json:"idempotency_key,omitempty"`
}
