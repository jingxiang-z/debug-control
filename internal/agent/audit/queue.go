package audit

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	commonv1 "github.com/jingxiang-z/sreplane/pkg/proto/common/v1"
)

// RecordType indicates the type of audit record.
type RecordType string

const (
	RecordTypeExec RecordType = "exec"
	RecordTypeLog  RecordType = "log"
)

// Record represents a single audit event with retry metadata.
type Record struct {
	// Metadata for retry logic
	ID          string     `json:"id"`
	Type        RecordType `json:"type"`
	EnqueuedAt  int64      `json:"enqueued_at"`  // Unix milliseconds
	Attempts    int        `json:"attempts"`     // Number of send attempts
	LastAttempt int64      `json:"last_attempt"` // Unix milliseconds of last attempt

	// Actual audit payload (one of these will be set)
	ExecTrailer *commonv1.ExecTrailer `json:"exec_trailer,omitempty"`
	LogTrailer  *commonv1.LogTrailer  `json:"log_trailer,omitempty"`
}

// Queue manages local audit record queue with disk persistence.
type Queue struct {
	mu       sync.Mutex
	queue    []*Record
	maxSize  int
	filePath string
	logger   interface{ Warn(msg string, args ...any) }
}

// QueueConfig holds configuration for the audit queue.
type QueueConfig struct {
	MaxSize  int
	FilePath string
	Logger   interface{ Warn(msg string, args ...any) }
}

// NewQueue creates a new audit queue and loads existing records from disk.
func NewQueue(config QueueConfig) (*Queue, error) {
	if config.MaxSize <= 0 {
		config.MaxSize = 1000 // Default max size
	}

	if config.FilePath == "" {
		return nil, fmt.Errorf("file path is required")
	}

	q := &Queue{
		maxSize:  config.MaxSize,
		filePath: config.FilePath,
		queue:    make([]*Record, 0, config.MaxSize),
		logger:   config.Logger,
	}

	// Ensure directory exists
	dir := filepath.Dir(config.FilePath)
	if err := os.MkdirAll(dir, 0750); err != nil {
		return nil, fmt.Errorf("failed to create audit queue directory: %w", err)
	}

	// Load existing records from disk
	if err := q.load(); err != nil {
		return nil, fmt.Errorf("failed to load audit queue: %w", err)
	}

	return q, nil
}

// Enqueue adds a record to the queue.
func (q *Queue) Enqueue(record *Record) error {
	if record == nil {
		return fmt.Errorf("record cannot be nil")
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	// Set enqueue timestamp if not already set
	if record.EnqueuedAt == 0 {
		record.EnqueuedAt = time.Now().UnixMilli()
	}

	// Drop oldest if queue is full (LRU eviction)
	if len(q.queue) >= q.maxSize {
		if q.logger != nil {
			q.logger.Warn("audit queue full, dropping oldest record",
				"queue_size", len(q.queue),
				"max_size", q.maxSize,
			)
		}
		q.queue = q.queue[1:]
	}

	// Add to queue
	q.queue = append(q.queue, record)

	// Persist to disk
	return q.persistLocked()
}

// Dequeue removes and returns up to n records from the front of the queue.
func (q *Queue) Dequeue(n int) []*Record {
	if n <= 0 {
		return nil
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.queue) == 0 {
		return nil
	}

	// Take up to n records
	count := n
	if count > len(q.queue) {
		count = len(q.queue)
	}

	records := make([]*Record, count)
	copy(records, q.queue[:count])

	// Remove from queue
	q.queue = q.queue[count:]

	// Persist updated queue to disk
	if err := q.persistLocked(); err != nil {
		if q.logger != nil {
			q.logger.Warn("failed to persist queue after dequeue", "err", err)
		}
	}

	return records
}

// finishUpload updates the exact entry returned by Peek. A skipped record may
// precede it, and a concurrent enqueue may have evicted it during the send.
func (q *Queue) finishUpload(record *Record, retry bool) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	i := slices.Index(q.queue, record)
	if i < 0 {
		return nil
	}
	q.queue = slices.Delete(q.queue, i, i+1)
	if retry {
		record.Attempts++
		record.LastAttempt = time.Now().UnixMilli()
		q.queue = append(q.queue, record)
	}
	return q.persistLocked()
}

// Size returns the current queue depth.
func (q *Queue) Size() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.queue)
}

// Peek returns up to n records without removing them.
func (q *Queue) Peek(n int) []*Record {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.queue) == 0 || n <= 0 {
		return nil
	}

	count := n
	if count > len(q.queue) {
		count = len(q.queue)
	}

	records := make([]*Record, count)
	copy(records, q.queue[:count])

	return records
}

// load reads records from the disk file (JSONL format).
func (q *Queue) load() error {
	file, err := os.Open(q.filePath)
	if err != nil {
		if os.IsNotExist(err) {
			// No existing queue file, start fresh
			return nil
		}
		return fmt.Errorf("failed to open queue file: %w", err)
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	loaded := 0

	for scanner.Scan() {
		var record Record
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			if q.logger != nil {
				q.logger.Warn("failed to parse audit record, skipping", "err", err)
			}
			continue
		}

		// Only load up to maxSize records
		if len(q.queue) >= q.maxSize {
			if q.logger != nil {
				q.logger.Warn("audit queue file exceeds max size, truncating")
			}
			break
		}

		q.queue = append(q.queue, &record)
		loaded++
	}

	if err := scanner.Err(); err != nil {
		return fmt.Errorf("error reading queue file: %w", err)
	}

	if q.logger != nil && loaded > 0 {
		q.logger.Warn("loaded audit records from disk", "count", loaded)
	}

	return nil
}

// persistLocked writes all records to disk. Caller must hold q.mu.
func (q *Queue) persistLocked() error {
	// Write to temp file first, then rename (atomic on POSIX)
	tmpPath := q.filePath + ".tmp"

	file, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0640)
	if err != nil {
		return fmt.Errorf("failed to create temp queue file: %w", err)
	}

	encoder := json.NewEncoder(file)
	for _, record := range q.queue {
		if err := encoder.Encode(record); err != nil {
			file.Close()
			os.Remove(tmpPath)
			return fmt.Errorf("failed to encode record: %w", err)
		}
	}

	if err := file.Sync(); err != nil {
		file.Close()
		os.Remove(tmpPath)
		return fmt.Errorf("failed to sync queue file: %w", err)
	}

	if err := file.Close(); err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("failed to close queue file: %w", err)
	}

	// Atomic rename
	if err := os.Rename(tmpPath, q.filePath); err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("failed to rename queue file: %w", err)
	}

	return nil
}
