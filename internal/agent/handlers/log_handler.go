package handlers

import (
	"context"

	"github.com/jingxiang-z/sreplane/internal/agent/logs"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

type logTailer interface {
	Tail(context.Context, *agentv1.LogRequest, logs.ChunkSender) (*agentv1.LogResult, error)
}

// HandleLogRequest processes a log streaming request.
func (h *Operations) HandleLogRequest(ctx context.Context, req *agentv1.LogRequest) error {
	requestID := req.GetRequestId()

	h.logger.Info("received log request",
		"request_id", requestID,
		"file_path", req.GetFilePath(),
		"journal_unit", req.GetJournalUnit(),
		"follow", req.GetFollow(),
	)

	// Validate request
	if requestID == "" {
		return h.ack(ctx, requestID, "REQUEST_ID_MISSING")
	}

	// Check source: must have exactly one of file_path or journal_unit
	hasFile := req.GetFilePath() != ""
	hasJournal := req.GetJournalUnit() != ""

	if !hasFile && !hasJournal {
		return h.ack(ctx, requestID, "SOURCE_MISSING")
	}

	if hasFile && hasJournal {
		return h.ack(ctx, requestID, "SOURCE_AMBIGUOUS")
	}

	return h.start(ctx, requestID, req.AuditId, func(task context.Context) *agentv1.LinkMsg { return h.streamLogs(task, req) })
}

func (h *Operations) streamLogs(ctx context.Context, req *agentv1.LogRequest) *agentv1.LinkMsg {
	requestID := req.GetRequestId()

	chunkSender := func(ctx context.Context, chunk *agentv1.LogChunk) error {
		select {
		case h.sendCh <- &agentv1.LinkMsg{Kind: &agentv1.LinkMsg_LogChunk{LogChunk: chunk}}:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	outcome, err := h.logTailer.Tail(ctx, req, chunkSender)
	if err != nil {
		h.logger.Error("log streaming failed", "request_id", requestID, "err", err)
	}
	return &agentv1.LinkMsg{Kind: &agentv1.LinkMsg_LogResult{LogResult: outcome}}
}
