package limiter

import (
	"context"
	"sync"
	"time"
)

// RateLimiter throttles streaming throughput to a max bytes-per-second budget.
type RateLimiter struct {
	rateBytesPerSec float64
	mu              sync.Mutex
	nextReady       time.Time
	sleeper         func(context.Context, time.Duration) error
}

// NewRateLimiter creates a limiter; maxBytesPerSec=0 disables rate limiting.
func NewRateLimiter(maxBytesPerSec uint64) *RateLimiter {
	if maxBytesPerSec == 0 {
		return nil
	}
	return newRateLimiterWithSleeper(maxBytesPerSec, defaultSleeper)
}

func newRateLimiterWithSleeper(maxBytesPerSec uint64, sleeper func(context.Context, time.Duration) error) *RateLimiter {
	return &RateLimiter{
		rateBytesPerSec: float64(maxBytesPerSec),
		sleeper:         sleeper,
	}
}

// Wait blocks until the limiter allows sending n bytes or context cancellation.
func (r *RateLimiter) Wait(ctx context.Context, n int) error {
	if r == nil || n <= 0 {
		return nil
	}

	delay := time.Duration(float64(time.Second) * float64(n) / r.rateBytesPerSec)

	r.mu.Lock()
	now := time.Now()
	if r.nextReady.IsZero() || now.After(r.nextReady) {
		r.nextReady = now
	}
	waitUntil := r.nextReady
	r.nextReady = r.nextReady.Add(delay)
	r.mu.Unlock()

	waitDuration := waitUntil.Sub(now)
	if waitDuration <= 0 {
		return nil
	}

	return r.sleeper(ctx, waitDuration)
}

func defaultSleeper(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
