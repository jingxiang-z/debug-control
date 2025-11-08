package handlers

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
)

func newExecHandler(t *testing.T) (*ExecHandler, chan *agentv1.LinkMsg) {
	t.Helper()
	sendCh := make(chan *agentv1.LinkMsg, 16)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return NewExecHandler(sendCh, logger), sendCh
}

func TestExecHandlerHandleExecReqValidatesRequests(t *testing.T) {
	handler, sendCh := newExecHandler(t)

	tests := []struct {
		name       string
		req        *agentv1.ExecReq
		wantReason string
	}{
		{
			name: "missing request id",
			req: &agentv1.ExecReq{
				Command:        "echo",
				TimeoutSec:     5,
				MaxOutputBytes: 1024,
			},
			wantReason: "REQUEST_ID_MISSING",
		},
		{
			name: "missing command",
			req: &agentv1.ExecReq{
				RequestId:      "req-1",
				TimeoutSec:     5,
				MaxOutputBytes: 1024,
			},
			wantReason: "COMMAND_MISSING",
		},
		{
			name: "missing timeout",
			req: &agentv1.ExecReq{
				RequestId:      "req-2",
				Command:        "echo",
				MaxOutputBytes: 1024,
			},
			wantReason: "TIMEOUT_INVALID",
		},
		{
			name: "missing max output bytes",
			req: &agentv1.ExecReq{
				RequestId:  "req-3",
				Command:    "echo",
				TimeoutSec: 5,
			},
			wantReason: "MAX_OUTPUT_BYTES_INVALID",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := handler.HandleExecReq(context.Background(), tt.req); err != nil {
				t.Fatalf("HandleExecReq returned error: %v", err)
			}

			select {
			case msg := <-sendCh:
				ack := msg.GetAck()
				if ack == nil {
					t.Fatal("expected ack message")
				}
				if ack.GetReason() != tt.wantReason || ack.GetOk() {
					t.Fatalf("expected NACK %s, got %+v", tt.wantReason, ack)
				}
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for ack")
			}
		})
	}
}

func TestExecHandlerRejectsDuplicateRequestID(t *testing.T) {
	handler, sendCh := newExecHandler(t)

	handler.activeExecs["dup"] = &execContext{
		ctx:    context.Background(),
		cancel: func() {},
	}

	req := &agentv1.ExecReq{
		RequestId:      "dup",
		Command:        "echo",
		TimeoutSec:     5,
		MaxOutputBytes: 1024,
	}

	if err := handler.HandleExecReq(context.Background(), req); err != nil {
		t.Fatalf("HandleExecReq returned error: %v", err)
	}

	select {
	case msg := <-sendCh:
		ack := msg.GetAck()
		if ack == nil || ack.GetReason() != "DUPLICATE_REQUEST_ID" || ack.GetOk() {
			t.Fatalf("expected duplicate request NACK, got %+v", ack)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for ack")
	}
}

func TestExecHandlerHandleExecReqSuccess(t *testing.T) {
	handler, sendCh := newExecHandler(t)

	req := &agentv1.ExecReq{
		RequestId:      "exec-success",
		Command:        "echo",
		Args:           []string{"hello world"},
		TimeoutSec:     5,
		MaxOutputBytes: 4096,
		PolicyRevision: "7",
	}

	if err := handler.HandleExecReq(context.Background(), req); err != nil {
		t.Fatalf("HandleExecReq returned error: %v", err)
	}

	select {
	case msg := <-sendCh:
		if ack := msg.GetAck(); ack == nil || !ack.GetOk() {
			t.Fatalf("expected ACK, got %+v", msg.GetAck())
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for ACK")
	}

	timeout := time.After(5 * time.Second)
	for {
		select {
		case msg := <-sendCh:
			if trailer := msg.GetExecTrailer(); trailer != nil {
				if trailer.GetExitCode() != 0 {
					t.Fatalf("expected exit code 0, got %+v", trailer)
				}
				if trailer.GetResolvedPath() == "" {
					t.Fatal("expected resolved path to be populated")
				}
				return
			}
		case <-timeout:
			t.Fatal("timed out waiting for exec trailer")
		}
	}
}

func TestExecHandlerCancelExec(t *testing.T) {
	handler, _ := newExecHandler(t)

	// Unknown ID should return error
	if err := handler.CancelExec("missing"); err == nil {
		t.Fatal("expected error when canceling unknown request")
	}

	cancelled := make(chan struct{}, 1)
	handler.activeExecs["exec-cancel"] = &execContext{
		ctx: context.Background(),
		cancel: func() {
			cancelled <- struct{}{}
		},
	}

	if err := handler.CancelExec("exec-cancel"); err != nil {
		t.Fatalf("CancelExec failed: %v", err)
	}

	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("expected cancel function to be invoked")
	}

	handler.mu.Lock()
	execCtx := handler.activeExecs["exec-cancel"]
	handler.mu.Unlock()
	if execCtx == nil || execCtx.cancelTimeMs == 0 {
		t.Fatal("expected cancelTimeMs to be recorded")
	}
}
