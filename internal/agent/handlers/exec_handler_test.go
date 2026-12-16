package handlers

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

func newExecHandler(t *testing.T) (*Operations, chan *agentv1.LinkMsg) {
	t.Helper()
	sendCh := make(chan *agentv1.LinkMsg, 16)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return New(sendCh, logger, nil), sendCh
}

func TestExecHandlerHandleExecRequestValidatesRequests(t *testing.T) {
	handler, sendCh := newExecHandler(t)

	tests := []struct {
		name       string
		req        *agentv1.ExecRequest
		wantReason string
	}{
		{
			name: "missing request id",
			req: &agentv1.ExecRequest{
				Command:        "echo",
				TimeoutSec:     5,
				MaxOutputBytes: 1024,
			},
			wantReason: "REQUEST_ID_MISSING",
		},
		{
			name: "missing command",
			req: &agentv1.ExecRequest{
				RequestId:      "req-1",
				TimeoutSec:     5,
				MaxOutputBytes: 1024,
			},
			wantReason: "COMMAND_MISSING",
		},
		{
			name: "missing timeout",
			req: &agentv1.ExecRequest{
				RequestId:      "req-2",
				Command:        "echo",
				MaxOutputBytes: 1024,
			},
			wantReason: "TIMEOUT_INVALID",
		},
		{
			name: "missing max output bytes",
			req: &agentv1.ExecRequest{
				RequestId:  "req-3",
				Command:    "echo",
				TimeoutSec: 5,
			},
			wantReason: "MAX_OUTPUT_BYTES_INVALID",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := handler.HandleExecRequest(context.Background(), tt.req); err != nil {
				t.Fatalf("HandleExecRequest returned error: %v", err)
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

	handler.active["dup"] = func() {}

	req := &agentv1.ExecRequest{
		RequestId:      "dup",
		Command:        "echo",
		TimeoutSec:     5,
		MaxOutputBytes: 1024,
	}

	if err := handler.HandleExecRequest(context.Background(), req); err != nil {
		t.Fatalf("HandleExecRequest returned error: %v", err)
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

func TestExecHandlerHandleExecRequestSuccess(t *testing.T) {
	handler, sendCh := newExecHandler(t)

	req := &agentv1.ExecRequest{
		RequestId:      "exec-success",
		Command:        "echo",
		Args:           []string{"hello world"},
		TimeoutSec:     5,
		MaxOutputBytes: 4096,
	}

	if err := handler.HandleExecRequest(context.Background(), req); err != nil {
		t.Fatalf("HandleExecRequest returned error: %v", err)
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
			if outcome := msg.GetExecResult(); outcome != nil {
				if outcome.GetExitCode() != 0 {
					t.Fatalf("expected exit code 0, got %+v", outcome)
				}
				if outcome.GetResolvedPath() == "" {
					t.Fatal("expected resolved path to be populated")
				}
				return
			}
		case <-timeout:
			t.Fatal("timed out waiting for exec outcome")
		}
	}
}
