package tests

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"

	"job-queue/internal/dto"
	apperrors "job-queue/errors"
	"job-queue/internal/repository"
	"job-queue/migration"
	"job-queue/model"
	"job-queue/worker"
)

var (
	testPool *pgxpool.Pool
	testRepo *repository.JobRepository
)

const testLeaseTTL = 10 * time.Second

func TestMain(m *testing.M) {
	_ = godotenv.Load("../.env")

	dbURL := os.Getenv("PGX_DATABASE_URL")
	if dbURL == "" {
		panic("PGX_DATABASE_URL not set")
	}

	var err error
	testPool, err = pgxpool.New(context.Background(), dbURL)
	if err != nil {
		panic("connect: " + err.Error())
	}

	migration.Run(context.Background(), testPool)
	testRepo = repository.NewJobRepository(testPool, testLeaseTTL, 3)

	code := m.Run()
	testPool.Close()
	os.Exit(code)
}

func truncate(t *testing.T) {
	t.Helper()
	if _, err := testPool.Exec(context.Background(), "TRUNCATE TABLE jobs"); err != nil {
		t.Fatalf("truncate: %v", err)
	}
}

func newTestWorkerPool(numWorkers int) *worker.Pool {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))
	return worker.NewPool(testRepo, numWorkers, testLeaseTTL, 50*time.Millisecond, 5*time.Second, logger)
}

// TestDurableSubmission — problem 1: jobs are persisted atomically; duplicates are rejected
func TestDurableSubmission(t *testing.T) {
	truncate(t)
	ctx := context.Background()

	key := "idem-key-1"
	req := &dto.SubmitJobRequest{
		Type:           model.JobTypeSendEmail,
		Payload:        []byte(`{"to":"a@b.com","subject":"hi","body":"hello"}`),
		IdempotencyKey: &key,
	}

	job, err := testRepo.CreateJob(ctx, req)
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}

	got, err := testRepo.GetJob(ctx, job.ID.String())
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if got.ID != job.ID {
		t.Errorf("ID mismatch: want %v, got %v", job.ID, got.ID)
	}
	if got.Status != model.StatusPending {
		t.Errorf("want status=pending, got %v", got.Status)
	}

	_, err = testRepo.CreateJob(ctx, req)
	if !errors.Is(err, apperrors.ErrDuplicateIdempotencyKey) {
		t.Errorf("want ErrDuplicateIdempotencyKey, got %v", err)
	}
}

// TestAtomicClaiming — problem 2: FOR UPDATE SKIP LOCKED prevents double-claiming
func TestAtomicClaiming(t *testing.T) {
	truncate(t)
	ctx := context.Background()

	_, err := testRepo.CreateJob(ctx, &dto.SubmitJobRequest{
		Type:    model.JobTypeProcessImage,
		Payload: []byte(`{"image_url":"x","width":100,"height":100}`),
	})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}

	const goroutines = 10
	start := make(chan struct{})
	results := make(chan *model.Job, goroutines)
	var wg sync.WaitGroup

	for i := range goroutines {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			job, _ := testRepo.ClaimJob(ctx, fmt.Sprintf("worker-%d", id))
			results <- job
		}(i)
	}

	close(start)
	wg.Wait()
	close(results)

	var claimed int
	for job := range results {
		if job != nil {
			claimed++
		}
	}
	if claimed != 1 {
		t.Errorf("want exactly 1 claim, got %d", claimed)
	}
}

// TestLeaseRecovery — problem 3: expired leases are reclaimed back to pending
func TestLeaseRecovery(t *testing.T) {
	truncate(t)
	ctx := context.Background()

	_, err := testRepo.CreateJob(ctx, &dto.SubmitJobRequest{
		Type:    model.JobTypeProcessImage,
		Payload: []byte(`{"image_url":"x","width":100,"height":100}`),
	})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}

	job, err := testRepo.ClaimJob(ctx, "worker-crash-test")
	if err != nil || job == nil {
		t.Fatalf("ClaimJob: err=%v job=%v", err, job)
	}

	// simulate worker crash by backdating the lease
	_, err = testPool.Exec(ctx,
		"UPDATE jobs SET lease_expires_at = NOW() - INTERVAL '1 second' WHERE id = $1", job.ID)
	if err != nil {
		t.Fatalf("expire lease: %v", err)
	}

	recovered, err := testRepo.RecoverExpiredLeases(ctx)
	if err != nil {
		t.Fatalf("RecoverExpiredLeases: %v", err)
	}
	if recovered != 1 {
		t.Errorf("want 1 recovered, got %d", recovered)
	}

	got, err := testRepo.GetJob(ctx, job.ID.String())
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if got.Status != model.StatusPending {
		t.Errorf("want pending after recovery, got %v", got.Status)
	}
	if got.WorkerID != nil {
		t.Errorf("want nil worker_id, got %v", *got.WorkerID)
	}
}

// TestRetryWithBackoff — problem 4: retry_count increments on each failure with
// exponential backoff applied; job moves to dead after exhausting all retries.
func TestRetryWithBackoff(t *testing.T) {
	truncate(t)
	ctx := context.Background()

	maxRetries := 3
	job, err := testRepo.CreateJob(ctx, &dto.SubmitJobRequest{
		Type:       model.JobTypeAlwaysFail,
		Payload:    []byte(`{}`),
		MaxRetries: &maxRetries,
	})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}

	type step struct {
		wantRetryCount int
		wantStatus     model.JobStatus
	}
	for _, s := range []step{
		{1, model.StatusPending},
		{2, model.StatusPending},
		{3, model.StatusDead},
	} {
		// backoff sets scheduled_at in the future — reset so ClaimJob can pick it up
		if _, err = testPool.Exec(ctx, "UPDATE jobs SET scheduled_at = NOW() WHERE id = $1", job.ID); err != nil {
			t.Fatalf("reset scheduled_at: %v", err)
		}

		claimed, err := testRepo.ClaimJob(ctx, "worker-test")
		if err != nil || claimed == nil {
			t.Fatalf("ClaimJob (attempt %d): err=%v job=%v", s.wantRetryCount, err, claimed)
		}

		if err := testRepo.FailJob(ctx, job.ID.String(), "permanent failure"); err != nil {
			t.Fatalf("FailJob: %v", err)
		}

		got, err := testRepo.GetJob(ctx, job.ID.String())
		if err != nil {
			t.Fatalf("GetJob: %v", err)
		}
		if got.RetryCount != s.wantRetryCount {
			t.Errorf("want retry_count=%d, got %d", s.wantRetryCount, got.RetryCount)
		}
		if got.Status != s.wantStatus {
			t.Errorf("want status=%v, got %v", s.wantStatus, got.Status)
		}
		t.Logf("attempt %d: status=%v retry_count=%d scheduled_at=%v",
			s.wantRetryCount, got.Status, got.RetryCount, got.ScheduledAt)
	}
}

// TestBoundedConcurrency — problem 5: pool never runs more than numWorkers jobs at once
func TestBoundedConcurrency(t *testing.T) {
	truncate(t)
	ctx := context.Background()

	const numJobs = 20
	const numWorkers = 3

	for i := range numJobs {
		if _, err := testRepo.CreateJob(ctx, &dto.SubmitJobRequest{
			Type:    "test_slow",
			Payload: []byte(`{}`),
		}); err != nil {
			t.Fatalf("CreateJob %d: %v", i, err)
		}
	}

	p := newTestWorkerPool(numWorkers)
	p.Register("test_slow", func(ctx context.Context, _ *model.Job) error {
		select {
		case <-time.After(300 * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})

	poolCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p.Start(poolCtx)

	var maxRunning int64
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		metrics, err := testRepo.GetMetrics(ctx)
		if err != nil {
			t.Fatalf("GetMetrics: %v", err)
		}
		if metrics.Running > maxRunning {
			maxRunning = metrics.Running
		}
		time.Sleep(50 * time.Millisecond)
	}

	cancel()
	p.Wait()

	if maxRunning > numWorkers {
		t.Errorf("concurrency exceeded: max running=%d, limit=%d", maxRunning, numWorkers)
	}
	t.Logf("max concurrent: %d (limit: %d)", maxRunning, numWorkers)
}

// TestGracefulShutdown — problem 6: in-flight jobs drain before the pool exits
func TestGracefulShutdown(t *testing.T) {
	truncate(t)
	ctx := context.Background()

	const numJobs = 5
	for range numJobs {
		if _, err := testRepo.CreateJob(ctx, &dto.SubmitJobRequest{
			Type:    model.JobTypeGenerateReport,
			Payload: []byte(`{"report_type":"monthly","user_id":"test-user"}`),
		}); err != nil {
			t.Fatalf("CreateJob: %v", err)
		}
	}

	p := newTestWorkerPool(numJobs)
	p.Register(model.JobTypeGenerateReport, worker.HandleGenerateReport)

	poolCtx, cancel := context.WithCancel(context.Background())
	p.Start(poolCtx)

	time.Sleep(400 * time.Millisecond) // let workers pick up all jobs

	cancel()  // trigger shutdown mid-execution
	p.Wait()  // blocks until all goroutines exit

	metrics, err := testRepo.GetMetrics(ctx)
	if err != nil {
		t.Fatalf("GetMetrics: %v", err)
	}
	if metrics.Running != 0 {
		t.Errorf("want 0 running after shutdown, got %d", metrics.Running)
	}
	t.Logf("after shutdown: pending=%d running=%d completed=%d failed=%d dead=%d",
		metrics.Pending, metrics.Running, metrics.Completed, metrics.Failed, metrics.Dead)
}
