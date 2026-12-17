package audit

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

// RecordType indicates the type of audit record.
type RecordType string

const (
	maxQueueLineSize = 4 << 20

	RecordTypeExec RecordType = "exec"
	RecordTypeLog  RecordType = "log"
)

// Record represents a single audit event with retry metadata.
type Record struct {
	// Preserve damaged and legacy lines without re-encoding partial data.
	raw []byte

	// Metadata for retry logic
	ID          string     `json:"id"`
	Type        RecordType `json:"type"`
	EnqueuedAt  int64      `json:"enqueued_at"`  // Unix milliseconds
	Attempts    int        `json:"attempts"`     // Number of send attempts
	LastAttempt int64      `json:"last_attempt"` // Unix milliseconds of last attempt

	// Preserve the historical JSON field names when loading older agent volumes.
	ExecResult *agentv1.ExecResult `json:"exec_trailer,omitempty"`
	LogResult  *agentv1.LogResult  `json:"log_trailer,omitempty"`
}

// Queue manages local audit record queue with disk persistence.
type Queue struct {
	mu       sync.Mutex
	dirty    bool
	reserved map[string]bool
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
		reserved: make(map[string]bool),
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

// Reserve protects unacknowledged results from eviction when work arrives faster than storage recovers.
func (q *Queue) Reserve(id string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.queue)+len(q.reserved) >= q.maxSize || q.reserved[id] || slices.ContainsFunc(q.queue, func(r *Record) bool { return r.ID == id }) {
		return false
	}
	q.reserved[id] = true
	return true
}

func (q *Queue) Release(id string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.reserved, id)
}

func (q *Queue) Acknowledge(id string) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	for i, r := range q.queue {
		if id != "" && r.ID == id && r.raw == nil {
			q.queue = slices.Delete(q.queue, i, i+1)
			q.dirty = true
			return q.flushLocked()
		}
	}
	return nil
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

	delete(q.reserved, record.ID)
	if len(q.queue)+len(q.reserved) >= q.maxSize {
		return fmt.Errorf("audit queue full")
	}
	// Add to queue
	q.queue = append(q.queue, record)

	q.dirty = true
	return q.flushLocked()
}

// markAttempts checkpoints a batch once. A concurrent acknowledgment may
// have removed a record or replaced it with a different record of the same ID.
func (q *Queue) markAttempts(records []*Record) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := time.Now().UnixMilli()
	for _, record := range records {
		if slices.Contains(q.queue, record) {
			record.Attempts++
			record.LastAttempt = now
			q.dirty = true
		}
	}
	return q.flushLocked()
}

// Flush retries a failed snapshot, including deletion of the last acknowledged result.
func (q *Queue) Flush() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.flushLocked()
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

	return slices.Clone(q.queue[:min(n, len(q.queue))])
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
	// Fail startup on oversized lines rather than rewriting a partial queue.
	scanner.Buffer(nil, maxQueueLineSize+1)
	for scanner.Scan() {
		var record Record
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			// Unmarshal can populate fields even when it returns an error.
			record = Record{raw: bytes.Clone(scanner.Bytes())}
			if q.logger != nil {
				q.logger.Warn("preserving malformed audit entry, cannot replay", "line", len(q.queue)+1, "err", err)
			}
		} else if recordToMessage(&record) == nil {
			record.raw = bytes.Clone(scanner.Bytes())
			if q.logger != nil {
				q.logger.Warn("preserving audit entry without a matching dispatch ID, cannot replay", "id", record.ID)
			}
		}
		q.queue = append(q.queue, &record)
	}

	if err := scanner.Err(); err != nil {
		return fmt.Errorf("error reading queue file: %w", err)
	}

	if q.logger != nil && len(q.queue) > 0 {
		q.logger.Warn("loaded audit records from disk", "count", len(q.queue))
	}

	return nil
}

// flushLocked publishes the complete snapshot before clearing dirty.
// Sync the directory too so the rename survives a crash.
func (q *Queue) flushLocked() error {
	if !q.dirty {
		return nil
	}
	dir, err := os.Open(filepath.Dir(q.filePath))
	if err != nil {
		return fmt.Errorf("open queue directory: %w", err)
	}
	defer dir.Close()

	file, err := os.CreateTemp(dir.Name(), "."+filepath.Base(q.filePath)+"-*")
	if err != nil {
		return fmt.Errorf("create queue snapshot: %w", err)
	}
	defer os.Remove(file.Name())
	if err := q.writeSnapshot(file); err != nil {
		file.Close()
		return fmt.Errorf("write queue snapshot: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close queue snapshot: %w", err)
	}
	if err := os.Rename(file.Name(), q.filePath); err != nil {
		return fmt.Errorf("publish queue snapshot: %w", err)
	}
	if err := dir.Sync(); err != nil {
		return fmt.Errorf("sync queue directory: %w", err)
	}
	q.dirty = false
	return nil
}

func (q *Queue) writeSnapshot(file *os.File) error {
	if err := file.Chmod(0640); err != nil {
		return err
	}
	w := bufio.NewWriter(file)
	encoder := json.NewEncoder(w)
	for _, r := range q.queue {
		if r.raw != nil {
			if _, err := w.Write(r.raw); err != nil {
				return err
			}
			if err := w.WriteByte('\n'); err != nil {
				return err
			}
		} else if err := encoder.Encode(r); err != nil {
			return err
		}
	}
	if err := w.Flush(); err != nil {
		return err
	}
	return file.Sync()
}
