package audit

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

func TestQueue_EnqueueAcknowledge(t *testing.T) {
	tmpDir := t.TempDir()
	queuePath := filepath.Join(tmpDir, "test.queue")

	q, err := NewQueue(QueueConfig{
		MaxSize:  10,
		FilePath: queuePath,
	})
	if err != nil {
		t.Fatalf("failed to create queue: %v", err)
	}

	// Enqueue some records
	for i := 0; i < 5; i++ {
		record := &Record{
			ID:   "test-id-" + string(rune('0'+i)),
			Type: RecordTypeExec,
			ExecResult: &agentv1.ExecResult{
				RequestId: "test-id-" + string(rune('0'+i)),
				ExitCode:  0,
			},
		}
		if err := q.Enqueue(record); err != nil {
			t.Fatalf("failed to enqueue record %d: %v", i, err)
		}
	}

	// Check size
	if size := q.Size(); size != 5 {
		t.Errorf("expected size 5, got %d", size)
	}

	records := q.Peek(3)
	for _, r := range records {
		if err := q.Acknowledge(r.ID); err != nil {
			t.Fatal(err)
		}
	}
	if len(records) != 3 {
		t.Errorf("expected 3 records, got %d", len(records))
	}

	// Check remaining size
	if size := q.Size(); size != 2 {
		t.Errorf("expected size 2, got %d", size)
	}

	// Verify persistence file exists
	if _, err := os.Stat(queuePath); os.IsNotExist(err) {
		t.Error("queue file does not exist")
	}
}

func TestQueue_Persistence(t *testing.T) {
	tmpDir := t.TempDir()
	queuePath := filepath.Join(tmpDir, "test.queue")

	// Create queue and add records
	q1, err := NewQueue(QueueConfig{
		MaxSize:  10,
		FilePath: queuePath,
	})
	if err != nil {
		t.Fatalf("failed to create queue: %v", err)
	}

	for i := 0; i < 3; i++ {
		record := &Record{
			ID:   "persisted-" + string(rune('0'+i)),
			Type: RecordTypeLog,
			LogResult: &agentv1.LogResult{
				RequestId: "persisted-" + string(rune('0'+i)),
				BytesSent: uint64(100 * i),
			},
		}
		if err := q1.Enqueue(record); err != nil {
			t.Fatalf("failed to enqueue record: %v", err)
		}
	}

	// Create a new queue from the same file
	q2, err := NewQueue(QueueConfig{
		MaxSize:  10,
		FilePath: queuePath,
	})
	if err != nil {
		t.Fatalf("failed to load queue: %v", err)
	}

	// Verify records were loaded
	if size := q2.Size(); size != 3 {
		t.Errorf("expected size 3 after loading, got %d", size)
	}

	// Verify content
	records := q2.Peek(1)
	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}

	if records[0].ID != "persisted-0" {
		t.Errorf("expected ID 'persisted-0', got %s", records[0].ID)
	}
}

func TestQueue_MaxSize(t *testing.T) {
	tmpDir := t.TempDir()
	queuePath := filepath.Join(tmpDir, "test.queue")

	q, err := NewQueue(QueueConfig{
		MaxSize:  3,
		FilePath: queuePath,
	})
	if err != nil {
		t.Fatalf("failed to create queue: %v", err)
	}

	for _, id := range []string{"a", "b", "c"} {
		if !q.Reserve(id) {
			t.Fatal(id)
		}
	}
	if q.Reserve("d") {
		t.Fatal("overbooked")
	}
	q.Release("c")
	if !q.Reserve("d") {
		t.Fatal("slot leaked")
	}
	for _, id := range []string{"a", "b", "d"} {
		if err := q.Enqueue(&Record{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	if q.Enqueue(&Record{ID: "e"}) == nil || q.Peek(1)[0].ID != "a" {
		t.Fatal("unacknowledged result evicted")
	}
}

func TestQueue_RetryUpload(t *testing.T) {
	tmpDir := t.TempDir()
	queuePath := filepath.Join(tmpDir, "test.queue")

	q, err := NewQueue(QueueConfig{
		MaxSize:  10,
		FilePath: queuePath,
	})
	if err != nil {
		t.Fatalf("failed to create queue: %v", err)
	}

	record := &Record{
		ID:   "retry-test",
		Type: RecordTypeExec,
		ExecResult: &agentv1.ExecResult{
			RequestId: "retry-test",
		},
		Attempts: 2,
	}

	if err := q.Enqueue(record); err != nil {
		t.Fatal(err)
	}
	if err := q.markAttempt(record); err != nil {
		t.Fatalf("failed to mark record as failed: %v", err)
	}

	if record.Attempts != 3 {
		t.Errorf("expected attempts to be 3, got %d", record.Attempts)
	}

	if record.LastAttempt == 0 {
		t.Error("expected LastAttempt to be set")
	}

	// Record should be in queue
	if size := q.Size(); size != 1 {
		t.Errorf("expected size 1, got %d", size)
	}
}

func TestQueue_LoadSkipsInvalidRecords(t *testing.T) {
	tmpDir := t.TempDir()
	queuePath := filepath.Join(tmpDir, "seed.queue")

	lines := []string{
		`{"id":"valid-exec","type":"exec","exec_trailer":{"request_id":"valid-exec"}}`,
		`this is not json`,
		`{"id":"valid-log","type":"log","log_trailer":{"request_id":"valid-log"}}`,
	}
	if err := os.WriteFile(queuePath, []byte(strings.Join(lines, "\n")), 0644); err != nil {
		t.Fatalf("failed to seed queue file: %v", err)
	}

	q, err := NewQueue(QueueConfig{
		MaxSize:  5,
		FilePath: queuePath,
	})
	if err != nil {
		t.Fatalf("NewQueue failed: %v", err)
	}

	if size := q.Size(); size != 2 {
		t.Fatalf("expected 2 valid records loaded, got %d", size)
	}
}

func TestQueue_PersistLockedError(t *testing.T) {
	tmpDir := t.TempDir()
	queuePath := filepath.Join(tmpDir, "test.queue")
	q, err := NewQueue(QueueConfig{
		MaxSize:  10,
		FilePath: queuePath,
	})
	if err != nil {
		t.Fatalf("failed to create queue: %v", err)
	}

	record := &Record{
		ID:   "persist",
		Type: RecordTypeExec,
		ExecResult: &agentv1.ExecResult{
			RequestId: "persist",
		},
	}
	if err := q.Enqueue(record); err != nil {
		t.Fatalf("failed to enqueue record: %v", err)
	}

	roDir := filepath.Join(tmpDir, "ro")
	if err := os.Mkdir(roDir, 0500); err != nil {
		t.Fatalf("failed to create read-only dir: %v", err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(roDir, 0700)
	})

	q.mu.Lock()
	q.filePath = filepath.Join(roDir, "blocked.queue")
	err = q.persistLocked()
	q.mu.Unlock()

	if err == nil {
		t.Fatal("expected persistLocked to fail for read-only directory")
	}
}
