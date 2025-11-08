package handlers

import (
	"context"
	"io"
	"log/slog"
	"testing"

	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
)

func newCancelHandler(t *testing.T) (*CancelHandler, *ExecHandler, *LogHandler) {
	t.Helper()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	sendCh := make(chan *agentv1.LinkMsg, 8)

	execHandler := NewExecHandler(sendCh, logger)
	logHandler := NewLogHandler(sendCh, logger)
	cancelHandler := NewCancelHandler(execHandler, logHandler, logger)
	return cancelHandler, execHandler, logHandler
}

func TestCancelHandlerCancelsExecRequest(t *testing.T) {
	handler, execHandler, _ := newCancelHandler(t)

	execCanceled := make(chan struct{}, 1)
	execHandler.activeExecs["exec-req"] = &execContext{
		ctx: context.Background(),
		cancel: func() {
			execCanceled <- struct{}{}
		},
	}

	err := handler.HandleCancelReq(&agentv1.CancelReq{RequestId: "exec-req"})
	if err != nil {
		t.Fatalf("HandleCancelReq returned error: %v", err)
	}

	select {
	case <-execCanceled:
	default:
		t.Fatal("expected exec cancellation to be invoked")
	}
}

func TestCancelHandlerCancelsLogRequest(t *testing.T) {
	handler, _, logHandler := newCancelHandler(t)

	logCanceled := make(chan struct{}, 1)
	logHandler.activeLogs["log-req"] = &logContext{
		ctx: context.Background(),
		cancel: func() {
			logCanceled <- struct{}{}
		},
	}

	err := handler.HandleCancelReq(&agentv1.CancelReq{RequestId: "log-req"})
	if err != nil {
		t.Fatalf("HandleCancelReq returned error: %v", err)
	}

	select {
	case <-logCanceled:
	default:
		t.Fatal("expected log cancellation to be invoked")
	}
}

func TestCancelHandlerIgnoresUnknownRequests(t *testing.T) {
	handler, _, _ := newCancelHandler(t)

	if err := handler.HandleCancelReq(&agentv1.CancelReq{RequestId: "missing"}); err != nil {
		t.Fatalf("expected nil error for unknown request, got %v", err)
	}
}

func TestCancelHandlerEmptyRequestID(t *testing.T) {
	handler, _, _ := newCancelHandler(t)

	if err := handler.HandleCancelReq(&agentv1.CancelReq{}); err != nil {
		t.Fatalf("expected nil error for empty request id, got %v", err)
	}
}
