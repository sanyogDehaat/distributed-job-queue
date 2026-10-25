package migration

import (
	"context"
	_ "embed"
	"log"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/001_create_jobs.sql
var migrationSQL string

func Run(ctx context.Context, pool *pgxpool.Pool) {
	_, err := pool.Exec(ctx, migrationSQL)
	if err != nil {
		log.Fatalf("Failed to run migration, error: %v", err)
	}
	log.Println("Migration ran successfully.")
}
