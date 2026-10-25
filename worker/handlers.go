package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"job-queue/model"
)

// SendEmailPayload is the expected payload for send_email jobs
type SendEmailPayload struct {
	To      string `json:"to"`
	Subject string `json:"subject"`
	Body    string `json:"body"`
}

// HandleSendEmail simulates sending an email.
// 10% random failure rate to demonstrate the retry path.
func HandleSendEmail(ctx context.Context, job *model.Job) error {
	var p SendEmailPayload
	if err := json.Unmarshal(job.Payload, &p); err != nil {
		return fmt.Errorf("invalid payload: %w", err)
	}

	if rand.IntN(10) == 0 {
		return errors.New("SMTP connection timeout: transient failure")
	}

	time.Sleep(50 * time.Millisecond)
	return nil
}

// ReportPayload is the expected payload for generate_report jobs
type ReportPayload struct {
	ReportType string `json:"report_type"`
	UserID     string `json:"user_id"`
}

// HandleGenerateReport simulates a slow report generation job (2-5s).
// Respects ctx cancellation — demonstrates graceful shutdown.
func HandleGenerateReport(ctx context.Context, job *model.Job) error {
	var p ReportPayload
	if err := json.Unmarshal(job.Payload, &p); err != nil {
		return fmt.Errorf("invalid payload: %w", err)
	}

	duration := time.Duration(2000+rand.IntN(3000)) * time.Millisecond

	select {
	case <-time.After(duration):
		return nil
	case <-ctx.Done():
		return ctx.Err() // job was cancelled mid-execution e.g. graceful shutdown
	}
}

// ImagePayload is the expected payload for process_image jobs
type ImagePayload struct {
	ImageURL string `json:"image_url"`
	Width    int    `json:"width"`
	Height   int    `json:"height"`
}

// HandleProcessImage simulates image processing (200-800ms).
// Always succeeds — demonstrates the normal happy path.
func HandleProcessImage(ctx context.Context, job *model.Job) error {
	var p ImagePayload
	if err := json.Unmarshal(job.Payload, &p); err != nil {
		return fmt.Errorf("invalid payload: %w", err)
	}

	duration := time.Duration(200+rand.IntN(600)) * time.Millisecond

	select {
	case <-time.After(duration):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// HandleAlwaysFail always returns an error.
// Demonstrates the dead-letter queue — job exhausts all retries and moves to dead.
func HandleAlwaysFail(_ context.Context, _ *model.Job) error {
	return errors.New("simulated permanent failure: this job type always fails")
}

// HandleFlakyJob fails 50% of the time.
// Demonstrates eventual success via retry.
func HandleFlakyJob(_ context.Context, job *model.Job) error {
	if rand.IntN(2) == 0 {
		return fmt.Errorf("transient error on attempt %d", job.RetryCount+1)
	}
	time.Sleep(100 * time.Millisecond)
	return nil
}
