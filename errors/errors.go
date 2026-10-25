package errors

import "errors"

var (
	ErrJobNotFound             = errors.New("Job not found")
	ErrDuplicateIdempotencyKey = errors.New("Duplicate idempotency key")
	ErrJobNotCancellable       = errors.New("Job cannot be cancelled in its current state")
)
