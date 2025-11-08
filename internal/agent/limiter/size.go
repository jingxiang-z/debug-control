package limiter

import "sync"

// SizeLimiter enforces a maximum number of bytes that can be consumed. It can
// be used concurrently from multiple goroutines (e.g., stdout/stderr streams).
type SizeLimiter struct {
	maxBytes uint64
	hasLimit bool

	mu        sync.Mutex
	consumed  uint64
	truncated bool
}

// NewSizeLimiter creates a new SizeLimiter. If maxBytes is 0, the limiter never
// blocks but still tracks total bytes for reporting.
func NewSizeLimiter(maxBytes uint64) *SizeLimiter {
	return &SizeLimiter{
		maxBytes: maxBytes,
		hasLimit: maxBytes > 0,
	}
}

// Consume reserves up to n bytes, returning the actual number allowed along
// with whether the limit is now exhausted.
func (l *SizeLimiter) Consume(n int) (allowed int, limitHit bool) {
	if l == nil || n <= 0 {
		return 0, false
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if !l.hasLimit {
		l.consumed += uint64(n)
		return n, false
	}

	if l.consumed >= l.maxBytes {
		l.truncated = true
		return 0, true
	}

	remaining := l.maxBytes - l.consumed
	allowedBytes := uint64(n)
	if allowedBytes > remaining {
		allowedBytes = remaining
		l.truncated = true
	}

	l.consumed += allowedBytes
	return int(allowedBytes), l.consumed >= l.maxBytes
}

// Remaining returns the number of bytes left before hitting the cap.
func (l *SizeLimiter) Remaining() uint64 {
	if l == nil || !l.hasLimit {
		return ^uint64(0)
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.consumed >= l.maxBytes {
		return 0
	}

	return l.maxBytes - l.consumed
}

// Exceeded reports whether the cap has been fully consumed.
func (l *SizeLimiter) Exceeded() bool {
	if l == nil || !l.hasLimit {
		return false
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	return l.consumed >= l.maxBytes
}

// BytesSent returns total bytes that successfully passed through the limiter.
func (l *SizeLimiter) BytesSent() uint64 {
	if l == nil {
		return 0
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	return l.consumed
}

// Truncated reports whether the limiter ever had to truncate data.
func (l *SizeLimiter) Truncated() bool {
	if l == nil {
		return false
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	return l.truncated
}
