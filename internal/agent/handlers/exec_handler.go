package handlers

import (
	"context"

	"github.com/jingxiang-z/sreplane/internal/operation"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

// HandleExecRequest processes an execution request.
func (h *Operations) HandleExecRequest(ctx context.Context, req *agentv1.ExecRequest) error {
	requestID := req.GetRequestId()

	h.logger.Info("received exec request",
		"request_id", requestID,
		"command", req.GetCommand(),
		"args", req.GetArgs(),
	)

	// Validate request
	if requestID == "" {
		return h.ack(ctx, requestID, "REQUEST_ID_MISSING")
	}
	if !operation.ValidCommand(req.GetCommand()) {
		return h.ack(ctx, requestID, "COMMAND_MISSING")
	}
	if req.GetTimeoutSec() == 0 {
		return h.ack(ctx, requestID, "TIMEOUT_INVALID")
	}
	if req.GetMaxOutputBytes() == 0 {
		return h.ack(ctx, requestID, "MAX_OUTPUT_BYTES_INVALID")
	}

	return h.start(ctx, requestID, req.AuditId, func(task context.Context) *agentv1.LinkMsg { return h.executeCommand(task, req) })
}

func (h *Operations) executeCommand(ctx context.Context, req *agentv1.ExecRequest) *agentv1.LinkMsg {
	requestID := req.GetRequestId()

	// Create chunk sender that wraps chunks in LinkMsg
	chunkSender := func(execCtx context.Context, chunk *agentv1.ExecChunk) error {
		msg := &agentv1.LinkMsg{
			Kind: &agentv1.LinkMsg_ExecChunk{ExecChunk: chunk},
		}
		select {
		case h.sendCh <- msg:
			return nil
		case <-execCtx.Done():
			return execCtx.Err()
		}
	}

	// Execute the command
	result, err := h.executor.Execute(ctx, req, chunkSender)

	outcome := &agentv1.ExecResult{
		RequestId: requestID, AuditId: req.AuditId,
	}

	if err != nil {
		h.logger.Error("execution failed", "request_id", requestID, "err", err)
		outcome.ExitCode = -1
		outcome.Note = operation.Denied
		if result != nil {
			outcome.Note = result.Note
		}
	} else if result != nil {
		// Execution completed (may have failed, but was attempted)
		outcome.ExitCode = result.ExitCode
		outcome.Note = result.Note
		outcome.ResolvedPath = result.ResolvedPath
		outcome.BytesStdout = result.BytesStdout
		outcome.BytesStderr = result.BytesStderr
		outcome.Sha256StdoutHex = result.SHA256StdoutHex
		outcome.Sha256StderrHex = result.SHA256StderrHex
		outcome.TruncatedStdout = result.TruncatedStdout
		outcome.TruncatedStderr = result.TruncatedStderr
		outcome.StartUnixMs = result.StartUnixMs
		outcome.EndUnixMs = result.EndUnixMs
	}

	return &agentv1.LinkMsg{Kind: &agentv1.LinkMsg_ExecResult{ExecResult: outcome}}
}
