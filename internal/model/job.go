package model

import (
	"encoding/json"
	"time"
)

const (
	StatusPending    = "PENDING"
	StatusProcessing = "PROCESSING"
	StatusRetrying   = "RETRYING"
	StatusCompleted  = "COMPLETED"
	StatusDeadLetter = "DEAD_LETTER"
)

var Statuses = []string{StatusPending, StatusProcessing, StatusRetrying, StatusCompleted, StatusDeadLetter}

func ValidStatus(s string) bool {
	for _, v := range Statuses {
		if v == s {
			return true
		}
	}
	return false
}

type Job struct {
	ID             string          `json:"id"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	Status         string          `json:"status"`
	Attempts       int             `json:"attempts"`
	MaxAttempts    int             `json:"max_attempts"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	LastError      string          `json:"last_error,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
}

type CreateJobRequest struct {
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	IdempotencyKey string          `json:"idempotency_key"`
	MaxAttempts    int             `json:"max_attempts"`
}

type StatsResponse struct {
	Jobs          map[string]int   `json:"jobs"`
	Queues        map[string]int64 `json:"queues"`
	Workers       int              `json:"workers"`
	UptimeSeconds int64            `json:"uptime_seconds"`
}
