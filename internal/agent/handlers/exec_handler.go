package handlers

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jingxiang-z/debug-control/internal/agent/executor"
	"github.com/jingxiang-z/debug-control/internal/agent/policy"
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
)

// ExecHandler handles command execution requests.
type ExecHandler struct {
	executor *executor.Executor
	sendCh   chan *agentv1.LinkMsg
	logger   *slog.Logger

	mu          sync.Mutex
	activeExecs map[string]*execContext
}

type execContext struct {
	ctx          context.Context
	cancel       context.CancelFunc
	cancelTimeMs int64 // Unix milliseconds when cancel was called
}

// NewExecHandler creates a new execution request handler.
func NewExecHandler(sendCh chan *agentv1.LinkMsg, policyCache *policy.Cache, logger *slog.Logger) *ExecHandler {
	return &ExecHandler{
		executor:    executor.New(policyCache, logger),
		sendCh:      sendCh,
		logger:      logger.With("handler", "exec"),
		activeExecs: make(map[string]*execContext),
	}
}

// HandleExecReq processes an execution request.
func (h *ExecHandler) HandleExecReq(ctx context.Context, req *agentv1.ExecReq) error {
	requestID := req.GetRequestId()
	
	h.logger.Info("received exec request",
		"request_id", requestID,
		"command", req.GetCommand(),
		"args", req.GetArgs(),
	)

	// Validate request
	if requestID == "" {
		return h.sendNack(requestID, "REQUEST_ID_MISSING")
	}
	if req.GetCommand() == "" {
		return h.sendNack(requestID, "COMMAND_MISSING")
	}

	// Check if request is already active
	h.mu.Lock()
	if _, exists := h.activeExecs[requestID]; exists {
		h.mu.Unlock()
		return h.sendNack(requestID, "DUPLICATE_REQUEST_ID")
	}

	// Create cancellable context for this execution
	execCtx, cancel := context.WithCancel(ctx)
	h.activeExecs[requestID] = &execContext{
		ctx:    execCtx,
		cancel: cancel,
	}
	h.mu.Unlock()

	// Send ACK
	if err := h.sendAck(requestID, true, ""); err != nil {
		h.logger.Error("failed to send ACK", "request_id", requestID, "err", err)
		h.cleanupExec(requestID)
		return err
	}

	// Execute in goroutine
	go h.executeCommand(execCtx, req)

	return nil
}

// executeCommand runs the command and sends results.
func (h *ExecHandler) executeCommand(ctx context.Context, req *agentv1.ExecReq) {
	requestID := req.GetRequestId()
	defer h.cleanupExec(requestID)

	// Create chunk sender that wraps chunks in LinkMsg
	chunkSender := func(chunk *commonv1.ExecChunk) {
		msg := &agentv1.LinkMsg{
			Kind: &agentv1.LinkMsg_ExecChunk{ExecChunk: chunk},
		}
		select {
		case h.sendCh <- msg:
		case <-ctx.Done():
			h.logger.Warn("context cancelled while sending chunk", "request_id", requestID)
		}
	}

	// Execute the command
	result, err := h.executor.Execute(ctx, req, chunkSender)

	// Build and send trailer
	trailer := &commonv1.ExecTrailer{
		RequestId: requestID,
	}

	if err != nil {
		// Execution failed (policy denial, etc.)
		h.logger.Error("execution failed", "request_id", requestID, "err", err)
		trailer.ExitCode = -1
		trailer.Note = "denied"
		if result != nil {
			trailer.Note = result.Note
		}
	} else if result != nil {
		// Execution completed (may have failed, but was attempted)
		trailer.ExitCode = result.ExitCode
		trailer.Note = result.Note
		trailer.PolicyRev = h.getPolicyRevision()
		trailer.ResolvedPath = result.ResolvedPath
		trailer.BytesStdout = result.BytesStdout
		trailer.BytesStderr = result.BytesStderr
		trailer.Sha256StdoutHex = result.SHA256StdoutHex
		trailer.Sha256StderrHex = result.SHA256StderrHex
		trailer.TruncatedStdout = result.TruncatedStdout
		trailer.TruncatedStderr = result.TruncatedStderr
		trailer.StartUnixMs = result.StartUnixMs
		trailer.EndUnixMs = result.EndUnixMs
	}

	// Send trailer
	trailerMsg := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_ExecTrailer{ExecTrailer: trailer},
	}
	select {
	case h.sendCh <- trailerMsg:
		h.logger.Info("sent exec trailer", "request_id", requestID, "exit_code", trailer.ExitCode)
	case <-ctx.Done():
		h.logger.Warn("context cancelled while sending trailer", "request_id", requestID)
	}
}

// sendAck sends an ACK or NACK message.
func (h *ExecHandler) sendAck(requestID string, ok bool, reason string) error {
	ack := &commonv1.Ack{
		RequestId: requestID,
		Ok:        ok,
		Reason:    reason,
	}
	msg := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_Ack{Ack: ack},
	}
	h.sendCh <- msg
	return nil
}

// sendNack is a convenience wrapper for sending a NACK.
func (h *ExecHandler) sendNack(requestID string, reason string) error {
	h.logger.Warn("sending NACK", "request_id", requestID, "reason", reason)
	return h.sendAck(requestID, false, reason)
}

// getPolicyRevision returns the current policy revision from cache.
func (h *ExecHandler) getPolicyRevision() string {
	// We don't have direct access to policyCache from handler, so return empty for now
	// The executor already validated policy before running
	return ""
}

// cleanupExec removes an execution from the active tracking map.
func (h *ExecHandler) cleanupExec(requestID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.activeExecs, requestID)
}

// CancelExec cancels a running execution.
func (h *ExecHandler) CancelExec(requestID string) error {
	h.mu.Lock()
	execCtx, exists := h.activeExecs[requestID]
	if !exists {
		h.mu.Unlock()
		return fmt.Errorf("request_id %q not found in active executions", requestID)
	}

	// Mark cancellation time
	execCtx.cancelTimeMs = time.Now().UnixMilli()
	h.mu.Unlock()

	// Cancel the context (triggers graceful shutdown in executor)
	execCtx.cancel()

	h.logger.Info("cancelled execution", "request_id", requestID)
	return nil
}

// GetCancelTime returns when a request was cancelled (0 if not cancelled).
func (h *ExecHandler) GetCancelTime(requestID string) int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	
	if execCtx, exists := h.activeExecs[requestID]; exists {
		return execCtx.cancelTimeMs
	}
	return 0
}
