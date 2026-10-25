package config

import (
	"log"
	"os"
	"strconv"
	"time"

	"github.com/joho/godotenv"
)

type Config struct {
	Port              string
	GormDatabaseURL   string
	DatabaseURL       string
	NumWorkers        int
	LeaseTTL          time.Duration
	PollInterval      time.Duration
	RecoveryInterval  time.Duration
	DefaultMaxRetries int
}

func LoadConfig() *Config {
	if err := godotenv.Load(".env"); err != nil {
		log.Fatalf("Failed to load ENV, error: %v.", err)
	}

	numWorkers, err := strconv.Atoi(os.Getenv("NUM_WORKERS"))
	if err != nil {
		numWorkers = 5
	}

	leaseTTL, err := time.ParseDuration(os.Getenv("LEASE_TTL"))
	if err != nil {
		leaseTTL = 30 * time.Second
	}

	pollInterval, err := time.ParseDuration(os.Getenv("POLL_INTERVAL"))
	if err != nil {
		pollInterval = 500 * time.Millisecond
	}

	recoveryInterval, err := time.ParseDuration(os.Getenv("RECOVERY_INTERVAL"))
	if err != nil {
		recoveryInterval = 15 * time.Second
	}

	defaultMaxRetries, err := strconv.Atoi(os.Getenv("DEFAULT_MAX_RETRIES"))
	if err != nil {
		defaultMaxRetries = 3
	}

	return &Config{
		Port:              os.Getenv("PORT"),
		GormDatabaseURL:   os.Getenv("GORM_DATABASE_URL"),
		DatabaseURL:       os.Getenv("PGX_DATABASE_URL"),
		NumWorkers:        numWorkers,
		LeaseTTL:          leaseTTL,
		PollInterval:      pollInterval,
		RecoveryInterval:  recoveryInterval,
		DefaultMaxRetries: defaultMaxRetries,
	}
}
