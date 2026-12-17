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
	if err := q.markAttempts([]*Record{record}); err != nil {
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

func TestQueuePreservesDamagedAndLegacyLines(t *testing.T) {
	cfg := QueueConfig{FilePath: filepath.Join(t.TempDir(), "audit.queue"), MaxSize: 5}
	lines := []string{
		`{"id":"legacy","type":"exec","unknown_field":"keep"}`,
		`{"id":"damaged","attempts":"bad","type":"exec","exec_trailer":{"audit_id":"damaged"}}`,
		strings.Repeat("x", 80<<10),
		`{"id":"valid","type":"log","log_trailer":{"audit_id":"valid"}}`,
		`{"truncated":`,
	}
	if err := os.WriteFile(cfg.FilePath, []byte(strings.Join(lines, "\n")), 0600); err != nil {
		t.Fatal(err)
	}
	q, err := NewQueue(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if q.Size() != 5 || q.Reserve("new") {
		t.Fatal("missing preserved entries")
	}
	u, err := NewUploader(UploaderConfig{Queue: q, SendFunc: func(m *agentv1.LinkMsg) error {
		if id := m.GetAuditReplay().GetLogResult().GetAuditId(); id != "valid" {
			t.Fatalf("unexpected replay %q", id)
		}
		return q.Acknowledge("valid")
	}})
	if err != nil {
		t.Fatal(err)
	}
	u.uploadBatch()
	data, err := os.ReadFile(cfg.FilePath)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != strings.Join([]string{lines[0], lines[1], lines[2], lines[4], ""}, "\n") {
		t.Fatal("lost or changed unreplayable lines")
	}
	q, err = NewQueue(cfg)
	if err != nil || q.Size() != 4 || !q.Reserve("new") {
		t.Fatalf("unexpected queue after restart: %v", err)
	}
}

func TestQueueRetriesFailedSnapshots(t *testing.T) {
	cfg := QueueConfig{FilePath: filepath.Join(t.TempDir(), "audit.queue")}
	q, err := NewQueue(cfg)
	if err != nil {
		t.Fatal(err)
	}
	// A directory at the destination forces rename to fail even when running as root.
	block := func() {
		t.Helper()
		if err := os.Mkdir(cfg.FilePath, 0700); err != nil {
			t.Fatal(err)
		}
	}
	recoverDisk := func() {
		t.Helper()
		if err := os.Remove(cfg.FilePath); err != nil {
			t.Fatal(err)
		}
		if err := q.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	block()
	record := &Record{ID: "a", Type: RecordTypeExec, ExecResult: &agentv1.ExecResult{AuditId: "a"}}
	if err := q.Enqueue(record); err == nil || q.Size() != 1 {
		t.Fatal("failed enqueue must retain result in memory and report failure")
	}
	recoverDisk()
	q, err = NewQueue(cfg)
	if err != nil || q.Size() != 1 || q.Peek(1)[0].ID != "a" {
		t.Fatalf("lost enqueue on restart: %v", err)
	}
	if err := os.Rename(cfg.FilePath, cfg.FilePath+".old"); err != nil {
		t.Fatal(err)
	}
	block()
	if err := q.Acknowledge("a"); err == nil || q.Size() != 0 {
		t.Fatal("failed acknowledgment must retire committed result and report failure")
	}
	recoverDisk()
	q, err = NewQueue(cfg)
	if err != nil || q.Size() != 0 {
		t.Fatalf("lost acknowledgment on restart: %v", err)
	}
	if files, err := os.ReadDir(filepath.Dir(cfg.FilePath)); err != nil || len(files) != 2 {
		t.Fatalf("leftover temp files: %v %v", files, err)
	}
}

func TestOversizedLineLeavesQueueIntact(t *testing.T) {
	cfg := QueueConfig{FilePath: filepath.Join(t.TempDir(), "audit.queue")}
	data := "{}\n" + strings.Repeat("x", maxQueueLineSize+1) + "\n{}\n"
	if err := os.WriteFile(cfg.FilePath, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewQueue(cfg); err == nil {
		t.Fatal("accepted partial queue")
	}
	got, err := os.ReadFile(cfg.FilePath)
	if err != nil || string(got) != data {
		t.Fatalf("original queue changed: %v", err)
	}
}
