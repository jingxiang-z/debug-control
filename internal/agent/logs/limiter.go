package logs

import "time"

// TimeoutWatcher helps enforce max duration limits.
type TimeoutWatcher struct {
	deadline time.Time
	enabled  bool
}

// NewTimeoutWatcher creates a timeout watcher with the given max duration in seconds.
// If maxDurationSec is 0, timeout watching is disabled.
func NewTimeoutWatcher(maxDurationSec uint32) *TimeoutWatcher {
	if maxDurationSec == 0 {
		return &TimeoutWatcher{enabled: false}
	}

	return &TimeoutWatcher{
		deadline: time.Now().Add(time.Duration(maxDurationSec) * time.Second),
		enabled:  true,
	}
}

// Exceeded returns true if the timeout has been exceeded.
func (t *TimeoutWatcher) Exceeded() bool {
	if !t.enabled {
		return false
	}

	return time.Now().After(t.deadline)
}

// Remaining returns the duration remaining until timeout.
// Returns 0 if already exceeded or a very large duration if disabled.
func (t *TimeoutWatcher) Remaining() time.Duration {
	if !t.enabled {
		return time.Hour * 24 * 365 // ~1 year (effectively infinite)
	}

	remaining := time.Until(t.deadline)
	if remaining < 0 {
		return 0
	}

	return remaining
}
