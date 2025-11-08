package logs

import (
	"testing"
	"time"
)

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
