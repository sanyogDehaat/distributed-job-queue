package store

import (
	"context"
	"log"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

var DB *gorm.DB
var Pool *pgxpool.Pool

func ConnectDB() {
	dsn := os.Getenv("GORM_DATABASE_URL")

	var err error
	DB, err = gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		log.Fatalf("Failed to connect to database via GORM, error: %v", err)
	}

	Pool, err = pgxpool.New(context.Background(), os.Getenv("PGX_DATABASE_URL"))
	if err != nil {
		log.Fatalf("Failed to create pgx pool, error: %v", err)
	}

	if err = Pool.Ping(context.Background()); err != nil {
		log.Fatalf("Failed to ping database via pgx, error: %v", err)
	}

	log.Println("Connected to DB successfully.")
}
