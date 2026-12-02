// Package retry provides retry helpers for operations that can fail.
package retry

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/cenkalti/backoff/v7"
)

const (
	maxRetries    = 100
	maxIntervalMS = int(time.Hour / time.Millisecond)
)

type Config struct {
	MaxRetries        int `json:"max_retries,default=3"`
	InitialIntervalMS int `json:"initial_interval_ms,default=200"`
	MaxIntervalMS     int `json:"max_interval_ms,default=2000"`
}

type Retry struct {
	config Config
}

func DefaultConfig() Config {
	return Config{
		MaxRetries:        3,
		InitialIntervalMS: 200,
		MaxIntervalMS:     2000,
	}
}

func (c Config) Validate() error {
	if c.MaxRetries < 0 {
		return errors.New("max_retries cannot be negative")
	}
	if c.MaxRetries > maxRetries {
		return fmt.Errorf("max_retries cannot exceed %d", maxRetries)
	}
	if c.InitialIntervalMS <= 0 {
		return errors.New("initial_interval_ms must be positive")
	}
	if c.MaxIntervalMS > maxIntervalMS {
		return fmt.Errorf("max_interval_ms cannot exceed %d", maxIntervalMS)
	}
	if c.MaxIntervalMS < c.InitialIntervalMS {
		return errors.New("max_interval_ms must be greater than or equal to initial_interval_ms")
	}
	return nil
}

func New(cfg Config) (*Retry, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid retry config: %w", err)
	}
	return &Retry{config: cfg}, nil
}

// Do calls operation up to MaxRetries additional times after failures.
// Errors rejected by shouldRetry are returned immediately without retrying.
func (r *Retry) Do(ctx context.Context, operation func() error, shouldRetry func(error) bool) error {
	if r == nil {
		return errors.New("retry instance cannot be nil")
	}
	if ctx == nil {
		return errors.New("retry context cannot be nil")
	}
	if operation == nil {
		return errors.New("retry operation cannot be nil")
	}

	b := backoff.NewExponentialBackOff()
	b.InitialInterval = time.Duration(r.config.InitialIntervalMS) * time.Millisecond
	b.MaxInterval = time.Duration(r.config.MaxIntervalMS) * time.Millisecond
	b.Multiplier = 2
	b.RandomizationFactor = 0

	_, err := backoff.Retry(ctx, func() (struct{}, error) {
		err := operation()
		if err != nil && shouldRetry != nil && !shouldRetry(err) {
			return struct{}{}, backoff.Permanent(err)
		}
		return struct{}{}, err
	},
		backoff.WithBackOff(b),
		backoff.WithMaxTries(uint(r.config.MaxRetries)+1),
		backoff.WithMaxElapsedTime(0),
	)
	if err == nil {
		return nil
	}
	if retryErr := backoff.AsRetryError(err); retryErr != nil {
		if ctx.Err() != nil &&
			!errors.Is(retryErr.Cause, backoff.ErrExhausted) &&
			!errors.Is(retryErr.Cause, backoff.ErrPermanent) &&
			!errors.Is(retryErr.Cause, backoff.ErrMaxElapsedTime) {
			return ctx.Err()
		}
		return retryErr.LastErr
	}
	return err
}
