package dto

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

type SubmitJobRequest struct {
	Type     string          `json:"type" binding:"required"`
	Payload  json.RawMessage `json:"payload"`
	Priority int             `json:"priority"`
	// pointer so we can distinguish between "client sent 0 retries" and "client didn't send it" — nil falls back to DEFAULT_MAX_RETRIES from env
	MaxRetries     *int    `json:"max_retries"`
	IdempotencyKey *string `json:"idempotency_key"`
	// pointer — nil means run immediately, set means delayed job (will not be claimed before this time)
	ScheduledAt *time.Time `json:"scheduled_at"`
}

type SubmitJobResponse struct {
	ID        uuid.UUID `json:"id"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}
