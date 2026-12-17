package handlers

import (
	"context"
	"time"

	"github.com/jingxiang-z/sreplane/internal/agent/logs"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

type fileTailer interface {
	TailFile(ctx context.Context, req *agentv1.LogRequest, chunkSender func(*agentv1.LogChunk)) (*logs.LogResult, error)
}

type journalTailer interface {
	TailJournal(ctx context.Context, req *agentv1.LogRequest, chunkSender func(*agentv1.LogChunk)) (*logs.LogResult, error)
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

	// Use the same deadline for a blocked send as for reading logs.
	if req.GetMaxDurationS() > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(req.GetMaxDurationS())*time.Second)
		defer cancel()
	}

	// A send can race the deadline. Count only chunks accepted by the channel.
	var delivered uint64
	chunkSender := func(chunk *agentv1.LogChunk) {
		msg := &agentv1.LinkMsg{
			Kind: &agentv1.LinkMsg_LogChunk{LogChunk: chunk},
		}
		select {
		case h.sendCh <- msg:
			delivered += uint64(len(chunk.Data))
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

	outcome := &agentv1.LogResult{
		RequestId: requestID, AuditId: req.AuditId,
	}

	if err != nil {
		h.logger.Error("log streaming failed", "request_id", requestID, "err", err)
		outcome.EndedReason = "error"
	}
	if result != nil {
		outcome.BytesSent = delivered
		outcome.Truncated = result.Truncated
		outcome.EndedReason = result.EndedReason
		outcome.StartUnixMs = result.StartUnixMs
		outcome.EndUnixMs = result.EndUnixMs
	}

	return &agentv1.LinkMsg{Kind: &agentv1.LinkMsg_LogResult{LogResult: outcome}}
}
