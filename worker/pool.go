package worker

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"job-queue/model"
)

type HandlerFunc func(ctx context.Context, job *model.Job) error

// Repository is the interface the worker pool needs from the database layer.
// Only the methods the pool actually uses — not the full repository.
type Repository interface {
	ClaimJob(ctx context.Context, workerID string) (*model.Job, error)
	CompleteJob(ctx context.Context, id string) error
	FailJob(ctx context.Context, id string, errMsg string) error
	RenewLease(ctx context.Context, id string, workerID string) error
	RecoverExpiredLeases(ctx context.Context) (int64, error)
}

type Pool struct {
	repo             Repository
	handlers         map[string]HandlerFunc
	numWorkers       int
	leaseTTL         time.Duration
	pollInterval     time.Duration
	recoveryInterval time.Duration
	logger           *slog.Logger
	wg               sync.WaitGroup
}

func NewPool(repo Repository, numWorkers int, leaseTTL, pollInterval, recoveryInterval time.Duration, logger *slog.Logger) *Pool {
	return &Pool{
		repo:             repo,
		handlers:         make(map[string]HandlerFunc),
		numWorkers:       numWorkers,
		leaseTTL:         leaseTTL,
		pollInterval:     pollInterval,
		recoveryInterval: recoveryInterval,
		logger:           logger,
	}
}

// Register registers a handler function for a job type.
// Must be called before Start.
func (p *Pool) Register(jobType string, handler HandlerFunc) {
	p.handlers[jobType] = handler
}

// Start spawns N worker goroutines and 1 recovery goroutine.
// All goroutines respect ctx — cancel it to trigger graceful shutdown.
func (p *Pool) Start(ctx context.Context) {
	for i := range p.numWorkers {
		workerID := fmt.Sprintf("worker-%d", i)
		p.wg.Add(1)
		go p.runWorker(ctx, workerID)
	}

	p.wg.Add(1)
	go p.runRecovery(ctx)

	p.logger.Info("worker pool started", "num_workers", p.numWorkers)
}

// Wait blocks until all worker and recovery goroutines have exited.
// Call this after cancelling the context to ensure clean shutdown.
func (p *Pool) Wait() {
	p.wg.Wait()
	p.logger.Info("worker pool stopped")
}

// runWorker is the main loop for a single worker goroutine.
// It continuously claims and executes jobs until ctx is cancelled.
func (p *Pool) runWorker(ctx context.Context, workerID string) {
	defer p.wg.Done()

	backoff := 500 * time.Millisecond

	for {
		if ctx.Err() != nil {
			return
		}

		job, err := p.repo.ClaimJob(ctx, workerID)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			p.logger.Error("failed to claim job", "worker_id", workerID, "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
				backoff = min(backoff*2, 30*time.Second)
			}
			continue
		}

		if job == nil {
			// no job available — reset backoff and wait poll interval
			backoff = 500 * time.Millisecond
			select {
			case <-ctx.Done():
				return
			case <-time.After(p.pollInterval):
			}
			continue
		}

		backoff = 500 * time.Millisecond
		p.executeJob(ctx, workerID, job)
	}
}

// executeJob runs a single job with a heartbeat goroutine keeping the lease alive.
func (p *Pool) executeJob(ctx context.Context, workerID string, job *model.Job) {
	log := p.logger.With(
		"job_id", job.ID,
		"job_type", job.Type,
		"worker_id", workerID,
		"attempt", job.RetryCount+1,
	)
	log.Info("job started")

	// child context so we can cancel the job independently from the pool shutdown
	jobCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// heartbeat goroutine — renews lease every leaseTTL/3
	// if renewal fails (e.g. DB down), cancel the job context
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		ticker := time.NewTicker(p.leaseTTL / 3)
		defer ticker.Stop()
		for {
			select {
			case <-jobCtx.Done():
				return
			case <-ticker.C:
				if err := p.repo.RenewLease(ctx, job.ID.String(), workerID); err != nil {
					log.Error("failed to renew lease, cancelling job", "err", err)
					cancel()
					return
				}
				log.Debug("lease renewed")
			}
		}
	}()

	handler, ok := p.handlers[job.Type]
	if !ok {
		cancel()
		<-heartbeatDone
		errMsg := fmt.Sprintf("no handler registered for job type: %s", job.Type)
		log.Error(errMsg)
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		if err := p.repo.FailJob(cleanupCtx, job.ID.String(), errMsg); err != nil {
			log.Error("failed to record job failure", "err", err)
		}
		return
	}

	start := time.Now()
	err := handler(jobCtx, job)
	cancel()
	<-heartbeatDone

	// use a detached context — ctx may be cancelled during graceful shutdown,
	// but we must still write the final job status to the DB
	cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cleanupCancel()

	if err != nil {
		log.Warn("job failed", "err", err, "duration_ms", time.Since(start).Milliseconds())
		if err := p.repo.FailJob(cleanupCtx, job.ID.String(), err.Error()); err != nil {
			log.Error("failed to record job failure", "err", err)
		}
		return
	}

	log.Info("job completed", "duration_ms", time.Since(start).Milliseconds())
	if err := p.repo.CompleteJob(cleanupCtx, job.ID.String()); err != nil {
		log.Error("failed to mark job completed", "err", err)
	}
}

// runRecovery ticks every recoveryInterval and resets stale running jobs back to pending.
func (p *Pool) runRecovery(ctx context.Context) {
	defer p.wg.Done()

	ticker := time.NewTicker(p.recoveryInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			recovered, err := p.repo.RecoverExpiredLeases(ctx)
			if err != nil {
				p.logger.Error("lease recovery failed", "err", err)
				continue
			}
			if recovered > 0 {
				p.logger.Info("recovered stale jobs", "count", recovered)
			}
		}
	}
}
