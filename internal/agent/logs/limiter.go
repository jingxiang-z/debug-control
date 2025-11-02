package logs

import (
	"time"
)

// SizeLimiter enforces a maximum total bytes limit.
type SizeLimiter struct {
	maxBytes  uint64
	bytesSent uint64
	hasLimit  bool // Whether there's a limit (vs unlimited)
	truncated bool
}

// NewSizeLimiter creates a size limiter with the given max bytes.
// If maxBytes is 0, size limiting is disabled but bytes are still tracked.
func NewSizeLimiter(maxBytes uint64) *SizeLimiter {
	return &SizeLimiter{
		maxBytes: maxBytes,
		hasLimit: maxBytes > 0,
	}
}

// Add records n bytes sent. Returns the actual number of bytes that can be sent
// (may be less than n if it would exceed the limit).
func (r *SizeLimiter) Add(n int) int {
	// Always track bytes sent (for audit)
	if !r.hasLimit {
		// No limit, accept all bytes
		r.bytesSent += uint64(n)
		return n
	}

	// Has limit, check if we exceed
	remaining := r.Remaining()
	if uint64(n) > remaining {
		// Can only send partial data
		r.truncated = true
		r.bytesSent += remaining
		return int(remaining)
	}

	r.bytesSent += uint64(n)
	return n
}

// Remaining returns the number of bytes remaining before hitting the limit.
func (r *SizeLimiter) Remaining() uint64 {
	if !r.hasLimit {
		return ^uint64(0) // Return max uint64 if unlimited
	}

	if r.bytesSent >= r.maxBytes {
		return 0
	}

	return r.maxBytes - r.bytesSent
}

// Exceeded returns true if the limit has been reached or exceeded.
func (r *SizeLimiter) Exceeded() bool {
	if !r.hasLimit {
		return false
	}

	return r.bytesSent >= r.maxBytes
}

// BytesSent returns the total number of bytes sent so far.
func (r *SizeLimiter) BytesSent() uint64 {
	return r.bytesSent
}

// Truncated returns true if data was truncated due to size limit.
func (r *SizeLimiter) Truncated() bool {
	return r.truncated
}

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
