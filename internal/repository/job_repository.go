package repository

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"job-queue/internal/dto"
	apperrors "job-queue/errors"
	"job-queue/model"
)

// jobColumns is the fixed column order used in every SELECT and RETURNING clause.
// order must match exactly what scanJob expects.
const jobColumns = `id, type, payload, status, priority, max_retries, retry_count,
	idempotency_key, worker_id, lease_expires_at,
	scheduled_at, created_at, updated_at,
	started_at, completed_at, failed_at, last_error`

type JobRepository struct {
	pool              *pgxpool.Pool
	leaseTTL          time.Duration
	defaultMaxRetries int
}

func NewJobRepository(pool *pgxpool.Pool, leaseTTL time.Duration, defaultMaxRetries int) *JobRepository {
	return &JobRepository{
		pool:              pool,
		leaseTTL:          leaseTTL,
		defaultMaxRetries: defaultMaxRetries,
	}
}

// scanJob scans a pgx row into a model.Job.
// column order must match jobColumns exactly.
func scanJob(row interface{ Scan(dest ...any) error }) (*model.Job, error) {
	var job model.Job
	var pgID pgtype.UUID // scan UUID as pgtype then convert to uuid.UUID
	var payload []byte   // scan JSONB as raw bytes then assign to json.RawMessage

	err := row.Scan(
		&pgID,
		&job.Type,
		&payload,
		&job.Status,
		&job.Priority,
		&job.MaxRetries,
		&job.RetryCount,
		&job.IdempotencyKey,
		&job.WorkerID,
		&job.LeaseExpiresAt,
		&job.ScheduledAt,
		&job.CreatedAt,
		&job.UpdatedAt,
		&job.StartedAt,
		&job.CompletedAt,
		&job.FailedAt,
		&job.LastError,
	)
	if err != nil {
		return nil, err
	}

	job.ID = uuid.UUID(pgID.Bytes)
	job.Payload = payload
	return &job, nil
}

// isUniqueViolation checks if the error is a PostgreSQL unique constraint violation (23505)
func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

// CreateJob inserts a new job. Returns ErrDuplicateIdempotencyKey if the key already exists.
func (r *JobRepository) CreateJob(ctx context.Context, req *dto.SubmitJobRequest) (*model.Job, error) {
	maxRetries := r.defaultMaxRetries
	if req.MaxRetries != nil {
		maxRetries = *req.MaxRetries
	}

	payload := req.Payload
	if len(payload) == 0 {
		payload = []byte("{}")
	}

	scheduledAt := time.Now()
	if req.ScheduledAt != nil {
		scheduledAt = *req.ScheduledAt
	}

	q := `INSERT INTO jobs (type, payload, priority, max_retries, idempotency_key, scheduled_at)
		  VALUES ($1, $2, $3, $4, $5, $6)
		  RETURNING ` + jobColumns

	row := r.pool.QueryRow(ctx, q,
		req.Type, payload, req.Priority, maxRetries, req.IdempotencyKey, scheduledAt,
	)

	job, err := scanJob(row)
	if err != nil {
		if isUniqueViolation(err) {
			return nil, apperrors.ErrDuplicateIdempotencyKey
		}
		return nil, err
	}
	return job, nil
}

// GetJob fetches a job by ID. Returns ErrJobNotFound if not found.
func (r *JobRepository) GetJob(ctx context.Context, id string) (*model.Job, error) {
	q := `SELECT ` + jobColumns + ` FROM jobs WHERE id = $1`

	job, err := scanJob(r.pool.QueryRow(ctx, q, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, apperrors.ErrJobNotFound
		}
		return nil, err
	}
	return job, nil
}

// ListJobs returns jobs filtered by status with pagination.
func (r *JobRepository) ListJobs(ctx context.Context, status *model.JobStatus, limit, offset int) ([]*model.Job, error) {
	var q string
	var args []any

	if status != nil {
		q = `SELECT ` + jobColumns + ` FROM jobs WHERE status = $1 ORDER BY created_at DESC LIMIT $2 OFFSET $3`
		args = []any{*status, limit, offset}
	} else {
		q = `SELECT ` + jobColumns + ` FROM jobs ORDER BY created_at DESC LIMIT $1 OFFSET $2`
		args = []any{limit, offset}
	}

	rows, err := r.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var jobs []*model.Job
	for rows.Next() {
		job, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}
	return jobs, rows.Err()
}

// ClaimJob atomically claims the next available pending job for a worker.
// Uses FOR UPDATE SKIP LOCKED — multiple workers calling this simultaneously
// each claim a different job without blocking each other.
// Returns nil, nil if no job is available — not an error.
func (r *JobRepository) ClaimJob(ctx context.Context, workerID string) (*model.Job, error) {
	q := `UPDATE jobs
		  SET status           = 'running',
		      worker_id        = $1,
		      lease_expires_at = NOW() + ($2 * INTERVAL '1 second'),
		      started_at       = COALESCE(started_at, NOW()),
		      updated_at       = NOW()
		  WHERE id = (
		      SELECT id FROM jobs
		      WHERE status = 'pending' AND scheduled_at <= NOW()
		      ORDER BY priority DESC, created_at ASC
		      FOR UPDATE SKIP LOCKED
		      LIMIT 1
		  )
		  RETURNING ` + jobColumns

	job, err := scanJob(r.pool.QueryRow(ctx, q, workerID, int(r.leaseTTL.Seconds())))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil // no job available, not an error
		}
		return nil, err
	}
	return job, nil
}

// CompleteJob marks a job as successfully completed.
func (r *JobRepository) CompleteJob(ctx context.Context, id string) error {
	q := `UPDATE jobs
		  SET status = 'completed', completed_at = NOW(), worker_id = NULL,
		      lease_expires_at = NULL, updated_at = NOW()
		  WHERE id = $1`
	_, err := r.pool.Exec(ctx, q, id)
	return err
}

// FailJob increments retry_count and either reschedules the job with exponential
// backoff + full jitter (status = pending) or moves it to dead if retries are exhausted.
// Full jitter: scheduled_at = NOW() + random(0, 2^retry_count seconds)
// prevents thundering herd — all failing jobs don't retry at the same moment.
func (r *JobRepository) FailJob(ctx context.Context, id string, errMsg string) error {
	q := `UPDATE jobs
		  SET retry_count      = retry_count + 1,
		      status           = CASE
		                             WHEN retry_count + 1 >= max_retries THEN 'dead'::job_status
		                             ELSE 'pending'::job_status
		                         END,
		      scheduled_at     = CASE
		                             WHEN retry_count + 1 >= max_retries THEN scheduled_at
		                             ELSE NOW() + (random() * (POWER(2, retry_count) * INTERVAL '1 second'))
		                         END,
		      failed_at        = CASE
		                             WHEN retry_count + 1 >= max_retries THEN NOW()
		                             ELSE failed_at
		                         END,
		      last_error       = $2,
		      worker_id        = NULL,
		      lease_expires_at = NULL,
		      updated_at       = NOW()
		  WHERE id = $1 AND status = 'running'`

	_, err := r.pool.Exec(ctx, q, id, errMsg)
	return err
}

// RenewLease extends the lease expiry for a running job.
// Called by the heartbeat goroutine every leaseTTL/3 seconds.
// Only renews if worker_id matches — prevents renewing someone else's lease.
func (r *JobRepository) RenewLease(ctx context.Context, id string, workerID string) error {
	q := `UPDATE jobs
		  SET lease_expires_at = NOW() + ($1 * INTERVAL '1 second'), updated_at = NOW()
		  WHERE id = $2 AND worker_id = $3 AND status = 'running'`
	_, err := r.pool.Exec(ctx, q, int(r.leaseTTL.Seconds()), id, workerID)
	return err
}

// RecoverExpiredLeases resets running jobs with expired leases back to pending.
// This is the crash recovery mechanism — if a worker dies without renewing its
// lease the job becomes claimable again by another worker.
func (r *JobRepository) RecoverExpiredLeases(ctx context.Context) (int64, error) {
	q := `UPDATE jobs
		  SET status = 'pending', worker_id = NULL, lease_expires_at = NULL, updated_at = NOW()
		  WHERE status = 'running' AND lease_expires_at < NOW()`

	result, err := r.pool.Exec(ctx, q)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

// GetMetrics returns a live count of jobs by status and average queue latency.
// avg_queue_latency_ms = average time a job spends in pending before a worker claims it.
func (r *JobRepository) GetMetrics(ctx context.Context) (*dto.MetricsResponse, error) {
	q := `SELECT
		      COUNT(*) FILTER (WHERE status = 'pending'),
		      COUNT(*) FILTER (WHERE status = 'running'),
		      COUNT(*) FILTER (WHERE status = 'completed'),
		      COUNT(*) FILTER (WHERE status = 'failed'),
		      COUNT(*) FILTER (WHERE status = 'dead'),
		      COALESCE(
		          AVG(EXTRACT(EPOCH FROM (started_at - created_at)) * 1000)
		          FILTER (WHERE started_at IS NOT NULL),
		      0)
		  FROM jobs`

	var m dto.MetricsResponse
	err := r.pool.QueryRow(ctx, q).Scan(
		&m.Pending, &m.Running, &m.Completed, &m.Failed, &m.Dead, &m.AvgQueueLatencyMs,
	)
	return &m, err
}

// CancelJob cancels a job only if it is still pending.
// Returns ErrJobNotFound if the job doesn't exist.
// Returns ErrJobNotCancellable if the job is already running, completed, dead or cancelled.
func (r *JobRepository) CancelJob(ctx context.Context, id string) error {
	q := `UPDATE jobs SET status = 'cancelled', updated_at = NOW()
		  WHERE id = $1 AND status = 'pending'`

	result, err := r.pool.Exec(ctx, q, id)
	if err != nil {
		return err
	}

	if result.RowsAffected() == 0 {
		var exists bool
		r.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM jobs WHERE id = $1)`, id).Scan(&exists)
		if !exists {
			return apperrors.ErrJobNotFound
		}
		return apperrors.ErrJobNotCancellable
	}
	return nil
}
