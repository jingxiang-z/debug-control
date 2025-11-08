package limiter

import (
	"sync"
	"testing"
)

func TestSizeLimiter_Disabled(t *testing.T) {
	lim := NewSizeLimiter(0)

	allowed, hit := lim.Consume(1000)
	if allowed != 1000 || hit {
		t.Fatalf("expected all bytes allowed without hit, got %d hit=%v", allowed, hit)
	}

	if lim.Exceeded() || lim.Truncated() {
		t.Fatalf("unlimited limiter should not exceed or truncate")
	}

	if lim.BytesSent() != 1000 {
		t.Fatalf("expected bytes tracked, got %d", lim.BytesSent())
	}
}

func TestSizeLimiter_EnforcesLimit(t *testing.T) {
	lim := NewSizeLimiter(1000)

	allowed, hit := lim.Consume(600)
	if allowed != 600 || hit {
		t.Fatalf("expected 600 allowed without hit, got %d hit=%v", allowed, hit)
	}

	allowed, hit = lim.Consume(500)
	if allowed != 400 || !hit {
		t.Fatalf("expected remaining 400 with hit, got %d hit=%v", allowed, hit)
	}

	if !lim.Exceeded() || !lim.Truncated() {
		t.Fatalf("limiter should be exceeded and truncated")
	}

	allowed, _ = lim.Consume(10)
	if allowed != 0 {
		t.Fatalf("expected zero allowance after limit hit, got %d", allowed)
	}
}

func TestSizeLimiter_Remaining(t *testing.T) {
	lim := NewSizeLimiter(1000)

	if rem := lim.Remaining(); rem != 1000 {
		t.Fatalf("expected 1000 remaining, got %d", rem)
	}

	lim.Consume(250)
	if rem := lim.Remaining(); rem != 750 {
		t.Fatalf("expected 750 remaining, got %d", rem)
	}

	lim.Consume(750)
	if rem := lim.Remaining(); rem != 0 {
		t.Fatalf("expected 0 remaining, got %d", rem)
	}
}

func TestSizeLimiter_Concurrent(t *testing.T) {
	lim := NewSizeLimiter(1000)

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			lim.Consume(150)
		}()
	}
	wg.Wait()

	if lim.BytesSent() > 1000 {
		t.Fatalf("bytes sent should not exceed 1000, got %d", lim.BytesSent())
	}
	if !lim.Truncated() {
		t.Fatalf("expected truncation after concurrent consumption")
	}
}
