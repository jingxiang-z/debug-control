package limiter

import (
	"context"
	"testing"
	"time"
)

func TestRateLimiter_WaitSchedulesDelay(t *testing.T) {
	var slept []time.Duration
	sleeper := func(ctx context.Context, d time.Duration) error {
		slept = append(slept, d)
		return nil
	}

	lim := newRateLimiterWithSleeper(100, sleeper) // 100 bytes/sec

	if err := lim.Wait(context.Background(), 50); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(slept) != 0 {
		t.Fatalf("first wait should not sleep, got %v", slept)
	}

	if err := lim.Wait(context.Background(), 100); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(slept) != 1 {
		t.Fatalf("expected one sleep call, got %d", len(slept))
	}
	if slept[0] < 400*time.Millisecond || slept[0] > 600*time.Millisecond {
		t.Fatalf("expected ~500ms sleep, got %v", slept[0])
	}
}

func TestRateLimiter_WaitHonorsContext(t *testing.T) {
	sleeper := func(ctx context.Context, d time.Duration) error {
		return ctx.Err()
	}

	lim := newRateLimiterWithSleeper(100, sleeper)

	// First wait seeds limiter without sleeping.
	if err := lim.Wait(context.Background(), 50); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := lim.Wait(ctx, 100); err != context.Canceled {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}
