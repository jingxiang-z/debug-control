package audit

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	commonv1 "github.com/jingxiang-z/sreplane/pkg/proto/common/v1"
)

func TestQueue_EnqueueDequeue(t *testing.T) {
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
			ExecTrailer: &commonv1.ExecTrailer{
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

	// Dequeue some records
	records := q.Dequeue(3)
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
			LogTrailer: &commonv1.LogTrailer{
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

	// Dequeue and verify content
	records := q2.Dequeue(1)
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

	// Enqueue more than max size
	for i := 0; i < 5; i++ {
		record := &Record{
			ID:   "test-" + string(rune('0'+i)),
			Type: RecordTypeExec,
			ExecTrailer: &commonv1.ExecTrailer{
				RequestId: "test-" + string(rune('0'+i)),
			},
		}
		if err := q.Enqueue(record); err != nil {
			t.Fatalf("failed to enqueue record: %v", err)
		}
	}

	// Size should be capped at max
	if size := q.Size(); size != 3 {
		t.Errorf("expected size 3 (capped), got %d", size)
	}

	// Oldest records should be dropped (0, 1 dropped, 2, 3, 4 remain)
	records := q.Dequeue(1)
	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}

	if records[0].ID != "test-2" {
		t.Errorf("expected oldest remaining ID 'test-2', got %s", records[0].ID)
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
		ExecTrailer: &commonv1.ExecTrailer{
			RequestId: "retry-test",
		},
		Attempts: 2,
	}

	if err := q.Enqueue(record); err != nil {
		t.Fatal(err)
	}
	if err := q.finishUpload(record, true); err != nil {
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
		ExecTrailer: &commonv1.ExecTrailer{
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

func TestQueueFinishUploadAfterEviction(t *testing.T) {
	q, err := NewQueue(QueueConfig{FilePath: filepath.Join(t.TempDir(), "audit.queue"), MaxSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	first := &Record{ID: "reused"}
	replacement := &Record{ID: first.ID}
	for _, record := range []*Record{first, replacement} {
		if err := q.Enqueue(record); err != nil {
			t.Fatal(err)
		}
	}
	for _, retry := range []bool{false, true} {
		if err := q.finishUpload(first, retry); err != nil {
			t.Fatal(err)
		}
		if got := q.Peek(2); len(got) != 1 || got[0] != replacement {
			t.Fatal("late upload result displaced the replacement record")
		}
	}
}
