package handlers

import (
	"context"
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/jingxiang-z/sreplane/internal/agent/audit"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

func TestSharedOperationIDs(t *testing.T) {
	h, ch := setupLogHandlerTest(t)
	h.fileTailer = newStubFileTailer()
	ctx := t.Context()
	if err := h.HandleLogRequest(ctx, &agentv1.LogRequest{RequestId: "id", Source: &agentv1.LogRequest_FilePath{FilePath: "test"}}); err != nil {
		t.Fatal(err)
	}
	if !(<-ch).GetAck().GetOk() {
		t.Fatal("log denied")
	}
	exec := &agentv1.ExecRequest{RequestId: "id", Command: "true", TimeoutSec: 1, MaxOutputBytes: 64}
	if err := h.HandleExecRequest(ctx, exec); err != nil {
		t.Fatal(err)
	}
	if (<-ch).GetAck().GetReason() != "DUPLICATE_REQUEST_ID" {
		t.Fatal("duplicate accepted")
	}
	if err := h.Cancel("id"); err != nil {
		t.Fatal(err)
	}
	if (<-ch).GetLogResult().GetEndedReason() != "canceled" {
		t.Fatal("missing cancellation")
	}
	if err := h.HandleExecRequest(ctx, exec); err != nil {
		t.Fatal(err)
	}
	if !(<-ch).GetAck().GetOk() {
		t.Fatal("ID not released")
	}
	h.Wait()
}

func TestBlockedAckCanceled(t *testing.T) {
	h, _ := setupLogHandlerTest(t)
	h.sendCh = make(chan *agentv1.LinkMsg)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := h.HandleLogRequest(ctx, &agentv1.LogRequest{RequestId: "id", Source: &agentv1.LogRequest_FilePath{FilePath: "test"}}); err != context.Canceled || len(h.active) != 0 {
		t.Fatal(err)
	}
}

func TestSessionLossWithFullSendQueue(t *testing.T) {
	q, err := audit.NewQueue(audit.QueueConfig{FilePath: filepath.Join(t.TempDir(), "queue"), MaxSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan *agentv1.LinkMsg, 1)
	h := New(ch, slog.Default(), q)
	stub := newStubFileTailer()
	h.fileTailer = stub
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := h.HandleLogRequest(ctx, &agentv1.LogRequest{RequestId: "id", AuditId: "first", Source: &agentv1.LogRequest_FilePath{FilePath: "test"}}); err != nil {
		t.Fatal(err)
	}
	<-stub.started
	if !(<-ch).GetAck().GetOk() {
		t.Fatal("log denied")
	}
	if err := h.HandleExecRequest(ctx, &agentv1.ExecRequest{RequestId: "other", AuditId: "second", Command: "true", TimeoutSec: 1, MaxOutputBytes: 32}); err != nil {
		t.Fatal(err)
	}
	cancel()
	h.Wait()
	if (<-ch).GetAck().GetReason() != "AUDIT_QUEUE_FULL" {
		t.Fatal("queue capacity exceeded")
	}
	if len(h.active) != 0 || q.Size() != 1 || q.Peek(1)[0].LogResult.GetEndedReason() != "canceled" {
		t.Fatal("lost terminal audit")
	}
}
