package audit

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

func TestReplayUntilCommit(t *testing.T) {
	cfg := QueueConfig{FilePath: filepath.Join(t.TempDir(), "audit.queue")}
	q, err := NewQueue(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range []*Record{
		{ID: "delayed", Type: RecordTypeLog, LogResult: &agentv1.LogResult{AuditId: "delayed"}, LastAttempt: time.Now().UnixMilli(), Attempts: 20},
		{ID: "legacy", Type: RecordTypeExec, ExecResult: &agentv1.ExecResult{RequestId: "exec"}},
		{ID: "exec", Type: RecordTypeExec, ExecResult: &agentv1.ExecResult{AuditId: "exec"}, Attempts: 20},
	} {
		if err := q.Enqueue(r); err != nil {
			t.Fatal(err)
		}
	}
	calls := 0
	u, err := NewUploader(UploaderConfig{Queue: q, SendFunc: func(msg *agentv1.LinkMsg) error {
		if msg.GetAuditReplay().GetExecResult().GetAuditId() != "exec" {
			t.Fatal(msg)
		}
		calls++
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	u.uploadBatch()
	u.uploadBatch()
	if calls != 1 {
		t.Fatal(calls)
	}
	q, err = NewQueue(cfg)
	if err != nil || q.Size() != 3 || q.Peek(3)[2].Attempts != 21 {
		t.Fatal("lost unconfirmed audit", err)
	}
	for range 2 {
		if err := q.Acknowledge("exec"); err != nil {
			t.Fatal(err)
		}
	}
	q, err = NewQueue(cfg)
	if err != nil || q.Size() != 2 {
		t.Fatal(err)
	}
}

func TestReplayFailureAndConcurrentAck(t *testing.T) {
	q, err := NewQueue(QueueConfig{FilePath: filepath.Join(t.TempDir(), "audit.queue")})
	if err != nil {
		t.Fatal(err)
	}
	r := &Record{ID: "logs", Type: RecordTypeLog, LogResult: &agentv1.LogResult{AuditId: "logs"}}
	if err := q.Enqueue(r); err != nil {
		t.Fatal(err)
	}
	u, err := NewUploader(UploaderConfig{Queue: q, SendFunc: func(m *agentv1.LinkMsg) error {
		if m.GetAuditReplay().GetLogResult() == nil {
			t.Fatal(m)
		}
		if r.Attempts == 0 {
			return errors.New("connection lost")
		}
		return q.Acknowledge("logs")
	}})
	if err != nil {
		t.Fatal(err)
	}
	u.uploadBatch()
	if r.Attempts != 1 || q.Size() != 1 {
		t.Fatal("missing retry")
	}
	r.LastAttempt = 0
	u.uploadBatch()
	if q.Size() != 0 {
		t.Fatal("acknowledged result requeued")
	}
}
