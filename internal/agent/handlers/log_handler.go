package handlers

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/jingxiang-z/debug-control/internal/agent/logs"
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
)

type fileTailer interface {
	TailFile(ctx context.Context, req *agentv1.LogReq, chunkSender func(*commonv1.LogChunk)) (*logs.LogResult, error)
}

type journalTailer interface {
	TailJournal(ctx context.Context, req *agentv1.LogReq, chunkSender func(*commonv1.LogChunk)) (*logs.LogResult, error)
}

// LogHandler handles log streaming requests.
type LogHandler struct {
	fileTailer    fileTailer
	journalTailer journalTailer
	sendCh        chan *agentv1.LinkMsg
	logger        *slog.Logger

	mu         sync.Mutex
	activeLogs map[string]*logContext
}

type logContext struct {
	ctx    context.Context
	cancel context.CancelFunc
}

// NewLogHandler creates a new log request handler.
func NewLogHandler(sendCh chan *agentv1.LinkMsg, logger *slog.Logger) *LogHandler {
	return &LogHandler{
		fileTailer:    logs.NewFileTailer(logger),
		journalTailer: logs.NewJournalTailer(logger),
		sendCh:        sendCh,
		logger:        logger.With("handler", "log"),
		activeLogs:    make(map[string]*logContext),
	}
}

// HandleLogReq processes a log streaming request.
func (h *LogHandler) HandleLogReq(ctx context.Context, req *agentv1.LogReq) error {
	requestID := req.GetRequestId()

	h.logger.Info("received log request",
		"request_id", requestID,
		"file_path", req.GetFilePath(),
		"journal_unit", req.GetJournalUnit(),
		"follow", req.GetFollow(),
	)

	// 1. Validate request
	if requestID == "" {
		return h.sendNack(requestID, "REQUEST_ID_MISSING")
	}

	// Check source: must have exactly one of file_path or journal_unit
	hasFile := req.GetFilePath() != ""
	hasJournal := req.GetJournalUnit() != ""

	if !hasFile && !hasJournal {
		return h.sendNack(requestID, "SOURCE_MISSING")
	}

	if hasFile && hasJournal {
		return h.sendNack(requestID, "SOURCE_AMBIGUOUS")
	}

	// 2. Check for duplicate request
	h.mu.Lock()
	if _, exists := h.activeLogs[requestID]; exists {
		h.mu.Unlock()
		return h.sendNack(requestID, "DUPLICATE_REQUEST_ID")
	}

	// Create cancellable context for this log stream
	logCtx, cancel := context.WithCancel(ctx)
	h.activeLogs[requestID] = &logContext{
		ctx:    logCtx,
		cancel: cancel,
	}
	h.mu.Unlock()

	// 3. Send ACK
	if err := h.sendAck(requestID, true, ""); err != nil {
		h.logger.Error("failed to send ACK", "request_id", requestID, "err", err)
		h.cleanupLog(requestID)
		return err
	}

	// 4. Stream logs in goroutine
	go h.streamLogs(logCtx, req)

	return nil
}

// streamLogs runs the log streaming and sends the trailer.
func (h *LogHandler) streamLogs(ctx context.Context, req *agentv1.LogReq) {
	requestID := req.GetRequestId()
	defer h.cleanupLog(requestID)

	// Create chunk sender that wraps chunks in LinkMsg
	chunkSender := func(chunk *commonv1.LogChunk) {
		msg := &agentv1.LinkMsg{
			Kind: &agentv1.LinkMsg_LogChunk{LogChunk: chunk},
		}
		select {
		case h.sendCh <- msg:
		case <-ctx.Done():
			h.logger.Warn("context cancelled while sending chunk", "request_id", requestID)
		}
	}

	// Route to appropriate tailer
	var result *logs.LogResult
	var err error

	if req.GetFilePath() != "" {
		result, err = h.fileTailer.TailFile(ctx, req, chunkSender)
	} else {
		result, err = h.journalTailer.TailJournal(ctx, req, chunkSender)
	}

	policyRev := req.GetPolicyRevision()

	// Build and send trailer
	trailer := &commonv1.LogTrailer{
		RequestId: requestID,
		PolicyRev: policyRev,
	}

	if err != nil {
		// Streaming failed (policy denial, file not found, etc.)
		h.logger.Error("log streaming failed", "request_id", requestID, "err", err)
		trailer.EndedReason = "error"
		if result != nil {
			// Use result from tailer if available
			trailer.PolicyRev = result.PolicyRev
			trailer.BytesSent = result.BytesSent
			trailer.Truncated = result.Truncated
			trailer.EndedReason = result.EndedReason
			trailer.StartUnixMs = result.StartUnixMs
			trailer.EndUnixMs = result.EndUnixMs
		}
	} else if result != nil {
		// Streaming completed (may have been cancelled or hit limits)
		trailer.PolicyRev = result.PolicyRev
		trailer.BytesSent = result.BytesSent
		trailer.Truncated = result.Truncated
		trailer.EndedReason = result.EndedReason
		trailer.StartUnixMs = result.StartUnixMs
		trailer.EndUnixMs = result.EndUnixMs
	}

	// Send trailer regardless of ctx state so control plane always sees terminal event.
	trailerMsg := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_LogTrailer{LogTrailer: trailer},
	}
	h.sendCh <- trailerMsg
	h.logger.Info("sent log trailer",
		"request_id", requestID,
		"ended_reason", trailer.EndedReason,
		"bytes_sent", trailer.BytesSent,
	)
}

// sendAck sends an ACK or NACK message.
func (h *LogHandler) sendAck(requestID string, ok bool, reason string) error {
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
func (h *LogHandler) sendNack(requestID string, reason string) error {
	h.logger.Warn("sending NACK", "request_id", requestID, "reason", reason)
	return h.sendAck(requestID, false, reason)
}

// cleanupLog removes a log stream from the active tracking map.
func (h *LogHandler) cleanupLog(requestID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.activeLogs, requestID)
}

// CancelLog cancels a running log stream.
func (h *LogHandler) CancelLog(requestID string) error {
	h.mu.Lock()
	logCtx, exists := h.activeLogs[requestID]
	if !exists {
		h.mu.Unlock()
		return fmt.Errorf("request_id %q not found in active log streams", requestID)
	}
	h.mu.Unlock()

	// Cancel the context
	logCtx.cancel()

	h.logger.Info("cancelled log stream", "request_id", requestID)
	return nil
}
