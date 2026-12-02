package retry

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestDoRetriesUntilSuccess(t *testing.T) {
	attempts := 0
	retryer := newTestRetry(t, Config{MaxRetries: 2, InitialIntervalMS: 1, MaxIntervalMS: 1})
	err := retryer.Do(context.Background(), func() error {
		attempts++
		if attempts < 2 {
			return errors.New("temporary failure")
		}
		return nil
	}, nil)

	assert.NoError(t, err)
	assert.Equal(t, 2, attempts)
}

func TestDoStopsWhenErrorIsNotRetriable(t *testing.T) {
	attempts := 0
	expectedErr := errors.New("permanent failure")
	retryer := newTestRetry(t, Config{MaxRetries: 3, InitialIntervalMS: 1, MaxIntervalMS: 1})
	err := retryer.Do(context.Background(), func() error {
		attempts++
		return expectedErr
	}, func(error) bool {
		return false
	})

	assert.ErrorIs(t, err, expectedErr)
	assert.Equal(t, 1, attempts)
}

func TestDoReturnsContextErrorDuringBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	attempts := 0
	done := make(chan struct{})
	go func() {
		defer close(done)
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()

	retryer := newTestRetry(t, Config{MaxRetries: 3, InitialIntervalMS: 1000, MaxIntervalMS: 1000})
	err := retryer.Do(ctx, func() error {
		attempts++
		return errors.New("temporary failure")
	}, nil)
	<-done

	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 1, attempts)
}

func TestDoRejectsInvalidInput(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxRetries = -1
	_, err := New(cfg)
	assert.Error(t, err)

	retryer := newTestRetry(t, DefaultConfig())
	assert.Error(t, retryer.Do(context.Background(), nil, nil))
}

func TestConfigValidateBounds(t *testing.T) {
	cfg := Config{
		MaxRetries:        maxRetries,
		InitialIntervalMS: maxIntervalMS,
		MaxIntervalMS:     maxIntervalMS,
	}
	assert.NoError(t, cfg.Validate())

	cfg.MaxRetries++
	assert.ErrorContains(t, cfg.Validate(), "max_retries cannot exceed")

	cfg = Config{
		MaxRetries:        0,
		InitialIntervalMS: maxIntervalMS + 1,
		MaxIntervalMS:     maxIntervalMS + 1,
	}
	assert.ErrorContains(t, cfg.Validate(), "max_interval_ms cannot exceed")
}

func newTestRetry(t *testing.T, cfg Config) *Retry {
	t.Helper()
	retryer, err := New(cfg)
	assert.NoError(t, err)
	return retryer
}
