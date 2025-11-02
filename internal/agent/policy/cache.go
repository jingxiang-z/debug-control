package policy

import (
	"fmt"
	"sync"
	"time"

	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
)

// Cache manages the local policy update with staleness tracking.
type Cache struct {
	mu            sync.RWMutex
	current       *agentv1.PolicyUpdate
	revision      string
	lastUpdateTime time.Time
	maxStaleness  time.Duration
}

// NewCache creates a new policy cache.
func NewCache() *Cache {
	return &Cache{
		maxStaleness: 5 * time.Minute,
	}
}

// Get retrieves the current policy update.
// Returns an error if no policy is set or if the policy is stale (fail-closed).
func (c *Cache) Get() (*agentv1.PolicyUpdate, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.current == nil {
		return nil, fmt.Errorf("no policy available (sealed)")
	}

	if c.IsStale() {
		return nil, fmt.Errorf("policy is stale (last update: %v, max age: %v)",
			time.Since(c.lastUpdateTime), c.maxStaleness)
	}

	return c.current, nil
}

// Update stores a new policy update and updates the timestamp.
func (c *Cache) Update(policy *agentv1.PolicyUpdate) error {
	if policy == nil {
		return fmt.Errorf("cannot update with nil policy")
	}

	if err := Validate(policy); err != nil {
		return fmt.Errorf("invalid policy: %w", err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	c.current = policy
	c.revision = policy.GetRevision()
	c.lastUpdateTime = time.Now()

	return nil
}

// GetRevision returns the current policy revision without checking staleness.
func (c *Cache) GetRevision() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.revision
}

// IsStale returns true if the policy hasn't been updated within maxStaleness.
// Note: This is called with and without lock, so don't acquire the lock here.
func (c *Cache) IsStale() bool {
	if c.lastUpdateTime.IsZero() {
		return true
	}
	return time.Since(c.lastUpdateTime) > c.maxStaleness
}

// LastUpdateTime returns when the policy was last successfully updated.
func (c *Cache) LastUpdateTime() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.lastUpdateTime
}
