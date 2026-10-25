package main

import (
	"context"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"

	"job-queue/config"
	handler "job-queue/internal/controller"
	"job-queue/internal/repository"
	"job-queue/internal/router"
	"job-queue/migration"
	"job-queue/model"
	"job-queue/store"
	"job-queue/worker"
)

var cfg *config.Config

func init() {
	gin.ForceConsoleColor()
	cfg = config.LoadConfig()
	store.ConnectDB()
	migration.Run(context.Background(), store.Pool)
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))

	repo := repository.NewJobRepository(store.Pool, cfg.LeaseTTL, cfg.DefaultMaxRetries)

	pool := worker.NewPool(repo, cfg.NumWorkers, cfg.LeaseTTL, cfg.PollInterval, cfg.RecoveryInterval, logger)
	pool.Register(model.JobTypeSendEmail, worker.HandleSendEmail)
	pool.Register(model.JobTypeGenerateReport, worker.HandleGenerateReport)
	pool.Register(model.JobTypeProcessImage, worker.HandleProcessImage)
	pool.Register(model.JobTypeAlwaysFail, worker.HandleAlwaysFail)
	pool.Register(model.JobTypeFlakyJob, worker.HandleFlakyJob)

	jobHandler := handler.NewJobHandler(repo)
	r := router.SetupRouter(jobHandler)

	srv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           r,
		ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool.Start(ctx)

	go func() {
		log.Printf("Server starting on port %s", cfg.Port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server error: %v", err)
		}
	}()

	// block until SIGTERM or SIGINT
	<-ctx.Done()
	log.Println("Shutdown signal received, draining workers...")

	// stop accepting new HTTP requests, wait for in-flight requests to finish
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP server shutdown error: %v", err)
	}

	// wait for all in-flight jobs to finish
	pool.Wait()
	log.Println("Shutdown complete.")
}
