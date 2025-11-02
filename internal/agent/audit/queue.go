package audit

import (
	"sync"
)

// Record represents a single audit event.
type Record struct {
	// TODO: Define audit record structure matching design
}

// Queue manages local audit record queue with disk persistence.
type Queue struct {
	mu      sync.Mutex
	queue   []*Record
	maxSize int
}

// NewQueue creates a new audit queue.
func NewQueue(maxSize int) *Queue {
	return &Queue{
		maxSize: maxSize,
		queue:   make([]*Record, 0, maxSize),
	}
}

// Enqueue adds a record to the queue.
func (q *Queue) Enqueue(record *Record) error {
	// TODO: Add to queue
	// TODO: Persist to disk
	// TODO: Drop oldest if full
	return nil
}

// Dequeue removes and returns up to n records.
func (q *Queue) Dequeue(n int) []*Record {
	// TODO: Remove from queue
	// TODO: Update disk storage
	return nil
}

// Size returns the current queue depth.
func (q *Queue) Size() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.queue)
}

