package logs

import (
	"testing"
	"time"
)

// TestSizeLimiter_Disabled tests unlimited size limiter
func TestSizeLimiter_Disabled(t *testing.T) {
	limiter := NewSizeLimiter(0) // 0 = disabled

	if limiter.hasLimit {
		t.Fatal("expected size limiter to have no limit")
	}

	// Should allow unlimited bytes
	actual := limiter.Add(1000000)
	if actual != 1000000 {
		t.Errorf("expected to add 1000000 bytes, got %d", actual)
	}

	if limiter.Exceeded() {
		t.Error("unlimited limiter should never be exceeded")
	}

	if limiter.Truncated() {
		t.Error("unlimited limiter should never truncate")
	}
}

// TestSizeLimiter_EnforcesLimit tests size limit enforcement
func TestSizeLimiter_EnforcesLimit(t *testing.T) {
	limiter := NewSizeLimiter(1000)

	if !limiter.hasLimit {
		t.Fatal("expected size limiter to have a limit")
	}

	// Add 600 bytes - should succeed fully
	actual := limiter.Add(600)
	if actual != 600 {
		t.Errorf("expected to add 600 bytes, got %d", actual)
	}
	if limiter.BytesSent() != 600 {
		t.Errorf("expected 600 bytes sent, got %d", limiter.BytesSent())
	}
	if limiter.Exceeded() {
		t.Error("should not be exceeded yet")
	}

	// Add 300 bytes - should succeed fully
	actual = limiter.Add(300)
	if actual != 300 {
		t.Errorf("expected to add 300 bytes, got %d", actual)
	}
	if limiter.BytesSent() != 900 {
		t.Errorf("expected 900 bytes sent, got %d", limiter.BytesSent())
	}
	if limiter.Exceeded() {
		t.Error("should not be exceeded yet")
	}

	// Add 200 bytes - should only add 100 (remaining capacity)
	actual = limiter.Add(200)
	if actual != 100 {
		t.Errorf("expected to add only 100 bytes (remaining), got %d", actual)
	}
	if limiter.BytesSent() != 1000 {
		t.Errorf("expected 1000 bytes sent, got %d", limiter.BytesSent())
	}
	if !limiter.Exceeded() {
		t.Error("should be exceeded now")
	}
	if !limiter.Truncated() {
		t.Error("should be marked as truncated")
	}

	// Further additions should return 0
	actual = limiter.Add(100)
	if actual != 0 {
		t.Errorf("expected to add 0 bytes (limit exceeded), got %d", actual)
	}
}

// TestSizeLimiter_Remaining tests remaining capacity calculation
func TestSizeLimiter_Remaining(t *testing.T) {
	limiter := NewSizeLimiter(1000)

	if limiter.Remaining() != 1000 {
		t.Errorf("expected 1000 bytes remaining, got %d", limiter.Remaining())
	}

	limiter.Add(300)
	if limiter.Remaining() != 700 {
		t.Errorf("expected 700 bytes remaining, got %d", limiter.Remaining())
	}

	limiter.Add(700)
	if limiter.Remaining() != 0 {
		t.Errorf("expected 0 bytes remaining, got %d", limiter.Remaining())
	}
}

// TestTimeoutWatcher_Disabled tests disabled timeout watcher
func TestTimeoutWatcher_Disabled(t *testing.T) {
	watcher := NewTimeoutWatcher(0) // 0 = disabled

	if watcher.enabled {
		t.Fatal("expected timeout watcher to be disabled")
	}

	if watcher.Exceeded() {
		t.Error("disabled watcher should never be exceeded")
	}

	remaining := watcher.Remaining()
	if remaining < time.Hour {
		t.Errorf("disabled watcher should return very large remaining time, got %v", remaining)
	}
}

// TestTimeoutWatcher_EnforcesTimeout tests timeout enforcement
func TestTimeoutWatcher_EnforcesTimeout(t *testing.T) {
	watcher := NewTimeoutWatcher(1) // 1 second

	if !watcher.enabled {
		t.Fatal("expected timeout watcher to be enabled")
	}

	// Should not be exceeded immediately
	if watcher.Exceeded() {
		t.Error("should not be exceeded immediately")
	}

	// Remaining should be close to 1 second
	remaining := watcher.Remaining()
	if remaining < 900*time.Millisecond || remaining > 1100*time.Millisecond {
		t.Errorf("expected remaining ~1s, got %v", remaining)
	}

	// Wait for timeout
	time.Sleep(1100 * time.Millisecond)

	// Should now be exceeded
	if !watcher.Exceeded() {
		t.Error("should be exceeded after timeout")
	}

	// Remaining should be 0 or negative
	remaining = watcher.Remaining()
	if remaining > 0 {
		t.Errorf("expected remaining <= 0 after timeout, got %v", remaining)
	}
}
