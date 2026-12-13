package audit

import (
	"context"
	"errors"
	"math/rand"
	"path/filepath"
	"sync"
	"testing"
	"time"

	agentv1 "github.com/jingxiang-z/sreplane/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/sreplane/pkg/proto/common/v1"
)

type noopAuditLogger struct{}

func (noopAuditLogger) Warn(string, ...any)  {}
func (noopAuditLogger) Info(string, ...any)  {}
func (noopAuditLogger) Debug(string, ...any) {}

func newTestQueue(t *testing.T) *Queue {
	t.Helper()

	queuePath := filepath.Join(t.TempDir(), "audit.queue")
	q, err := NewQueue(QueueConfig{
		MaxSize:  32,
		FilePath: queuePath,
		Logger:   noopAuditLogger{},
	})
	if err != nil {
		t.Fatalf("failed to create audit queue: %v", err)
	}
	return q
}

func TestNewUploaderValidation(t *testing.T) {
	q := newTestQueue(t)

	_, err := NewUploader(UploaderConfig{
		Queue: q,
	})
	if err == nil {
		t.Fatal("expected error when send func is missing")
	}

	_, err = NewUploader(UploaderConfig{
		SendFunc: func(*agentv1.LinkMsg) error { return nil },
	})
	if err == nil {
		t.Fatal("expected error when queue is missing")
	}
}

func TestUploaderUploadBatchSuccess(t *testing.T) {
	q := newTestQueue(t)
	err := q.Enqueue(&Record{
		ID:   "exec-1",
		Type: RecordTypeExec,
		ExecTrailer: &commonv1.ExecTrailer{
			RequestId: "exec-1",
			ExitCode:  0,
		},
	})
	if err != nil {
		t.Fatalf("failed to enqueue record: %v", err)
	}

	sent := make(chan *agentv1.LinkMsg, 1)
	uploader, err := NewUploader(UploaderConfig{
		Queue: q,
		SendFunc: func(msg *agentv1.LinkMsg) error {
			sent <- msg
			return nil
		},
		Logger: noopAuditLogger{},
	})
	if err != nil {
		t.Fatalf("failed to create uploader: %v", err)
	}

	uploader.uploadBatch()

	select {
	case msg := <-sent:
		if msg.GetExecTrailer() == nil {
			t.Fatal("expected exec trailer to be sent")
		}
	default:
		t.Fatal("expected record to be sent")
	}

	if size := q.Size(); size != 0 {
		t.Fatalf("expected queue to be empty after successful upload, got %d", size)
	}

	if len(uploader.rateLimits) != 0 {
		t.Fatalf("expected rate limits to be cleared after success, got %d entries", len(uploader.rateLimits))
	}
}

func TestUploaderUploadBatchRetryAndRateLimit(t *testing.T) {
	q := newTestQueue(t)
	record := &Record{
		ID:   "exec-retry",
		Type: RecordTypeExec,
		ExecTrailer: &commonv1.ExecTrailer{
			RequestId: "exec-retry",
			ExitCode:  0,
		},
	}
	if err := q.Enqueue(record); err != nil {
		t.Fatalf("failed to enqueue record: %v", err)
	}

	uploader, err := NewUploader(UploaderConfig{
		Queue: q,
		SendFunc: func(*agentv1.LinkMsg) error {
			return errors.New("boom")
		},
		Logger: noopAuditLogger{},
	})
	if err != nil {
		t.Fatalf("failed to create uploader: %v", err)
	}

	uploader.uploadBatch()

	if size := q.Size(); size != 1 {
		t.Fatalf("expected record to be re-queued, got size %d", size)
	}

	if record.Attempts != 1 {
		t.Fatalf("expected attempts to increment to 1, got %d", record.Attempts)
	}

	if next, ok := uploader.rateLimits[record.ID]; !ok {
		t.Fatal("expected rate limit entry after retry")
	} else if time.Until(next) <= 0 {
		t.Fatal("expected rate limit timestamp to be in the future")
	}

	// Should respect rate limit immediately after failure
	if uploader.shouldRetry(record) {
		t.Fatal("expected uploader to skip retry while rate limited")
	}
}

func TestUploaderUploadBatchDropsInvalidRecords(t *testing.T) {
	q := newTestQueue(t)
	if err := q.Enqueue(&Record{ID: "invalid", Type: RecordTypeExec}); err != nil {
		t.Fatalf("failed to enqueue invalid record: %v", err)
	}

	uploader, err := NewUploader(UploaderConfig{
		Queue: q,
		SendFunc: func(*agentv1.LinkMsg) error {
			return nil
		},
		Logger: noopAuditLogger{},
	})
	if err != nil {
		t.Fatalf("failed to create uploader: %v", err)
	}

	uploader.uploadBatch()

	if size := q.Size(); size != 0 {
		t.Fatalf("expected invalid record to be dropped, queue size %d", size)
	}
}

func TestUploaderShouldRetry(t *testing.T) {
	q := newTestQueue(t)
	uploader, err := NewUploader(UploaderConfig{
		Queue: q,
		SendFunc: func(*agentv1.LinkMsg) error {
			return nil
		},
		Logger: noopAuditLogger{},
	})
	if err != nil {
		t.Fatalf("failed to create uploader: %v", err)
	}

	record := &Record{ID: "rate-limited"}
	uploader.rateLimits[record.ID] = time.Now().Add(10 * time.Second)
	if uploader.shouldRetry(record) {
		t.Fatal("expected retry to be blocked while deadline is in the future")
	}

	uploader.rateLimits[record.ID] = time.Now().Add(-1 * time.Second)
	if !uploader.shouldRetry(record) {
		t.Fatal("expected retry to be allowed after deadline passes")
	}
}

func TestUploaderRecordToMessage(t *testing.T) {
	uploader := &Uploader{}

	if uploader.recordToMessage(nil) != nil {
		t.Fatal("expected nil record to produce nil message")
	}

	execMsg := uploader.recordToMessage(&Record{
		Type: RecordTypeExec,
		ExecTrailer: &commonv1.ExecTrailer{
			RequestId: "exec-id",
		},
	})
	if execMsg == nil || execMsg.GetExecTrailer() == nil {
		t.Fatal("expected exec record to produce exec trailer message")
	}

	logMsg := uploader.recordToMessage(&Record{
		Type: RecordTypeLog,
		LogTrailer: &commonv1.LogTrailer{
			RequestId: "log-id",
		},
	})
	if logMsg == nil || logMsg.GetLogTrailer() == nil {
		t.Fatal("expected log record to produce log trailer message")
	}

	if msg := uploader.recordToMessage(&Record{Type: "unknown"}); msg != nil {
		t.Fatal("expected unknown record type to return nil")
	}
}

func TestUploaderCalculateBackoff(t *testing.T) {
	uploader := &Uploader{}
	rand.Seed(1) // stabilize jitter

	delay := uploader.calculateBackoff(0)
	if delay < 900*time.Millisecond || delay > 1100*time.Millisecond {
		t.Fatalf("unexpected delay for attempt 0: %v", delay)
	}

	delay = uploader.calculateBackoff(10)
	maxWithJitter := time.Duration(float64(maxRetryDelay) * (1 + jitterFactor))
	if delay > maxWithJitter {
		t.Fatalf("expected delay to stay within jitter-adjusted cap %v, got %v", maxWithJitter, delay)
	}
}

func TestUploaderStartUploadsAndStops(t *testing.T) {
	q := newTestQueue(t)
	if err := q.Enqueue(&Record{
		ID:   "start-test",
		Type: RecordTypeExec,
		ExecTrailer: &commonv1.ExecTrailer{
			RequestId: "start-test",
		},
	}); err != nil {
		t.Fatalf("failed to enqueue seed record: %v", err)
	}

	sendNotified := make(chan struct{}, 1)
	uploader, err := NewUploader(UploaderConfig{
		Queue: q,
		SendFunc: func(*agentv1.LinkMsg) error {
			select {
			case sendNotified <- struct{}{}:
			default:
			}
			return nil
		},
		Logger: noopAuditLogger{},
	})
	if err != nil {
		t.Fatalf("failed to init uploader: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = uploader.Start(ctx)
	}()

	select {
	case <-sendNotified:
	case <-time.After(2 * time.Second):
		cancel()
		wg.Wait()
		t.Fatal("uploader did not attempt initial upload")
	}

	cancel()
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("uploader did not stop after cancellation")
	}
}

func TestUploadBatchPreservesDelayedRecord(t *testing.T) {
	for _, tc := range []struct {
		name      string
		invalid   bool
		attempts  int
		sendErr   error
		wantSends int
	}{
		{name: "success", wantSends: 1},
		{name: "retry", sendErr: errors.New("offline"), wantSends: 1},
		{name: "invalid", invalid: true},
		{name: "exhausted", attempts: maxRetryAttempts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := newTestQueue(t)
			delayed := &Record{ID: "delayed", Type: RecordTypeExec, ExecTrailer: &commonv1.ExecTrailer{RequestId: "delayed"}}
			ready := &Record{ID: "ready", Type: RecordTypeLog, Attempts: tc.attempts}
			if !tc.invalid {
				ready.LogTrailer = &commonv1.LogTrailer{RequestId: ready.ID}
			}
			for _, r := range []*Record{delayed, ready} {
				if err := q.Enqueue(r); err != nil {
					t.Fatal(err)
				}
			}
			sends := 0
			u, err := NewUploader(UploaderConfig{Queue: q, SendFunc: func(msg *agentv1.LinkMsg) error {
				if msg.GetLogTrailer().GetRequestId() != ready.ID {
					t.Fatal("wrong record sent")
				}
				sends++
				return tc.sendErr
			}})
			if err != nil {
				t.Fatal(err)
			}
			u.rateLimits[delayed.ID] = time.Now().Add(time.Hour)
			u.uploadBatch()
			if sends != tc.wantSends {
				t.Fatalf("sent %d records, want %d", sends, tc.wantSends)
			}
			reloaded, err := NewQueue(QueueConfig{FilePath: q.filePath})
			if err != nil {
				t.Fatal(err)
			}
			for name, queue := range map[string]*Queue{"memory": q, "disk": reloaded} {
				got := queue.Peek(batchSize)
				if len(got) == 0 || got[0].ID != delayed.ID || got[0].Attempts != 0 {
					t.Errorf("%s: delayed record lost or modified", name)
				}
				if tc.sendErr != nil {
					if len(got) != 2 || got[1].ID != ready.ID || got[1].Attempts != 1 {
						t.Errorf("%s: expected one retry behind delayed record", name)
					}
				} else if len(got) != 1 {
					t.Errorf("%s: expected only delayed record, got %d", name, len(got))
				}
			}
		})
	}
}
