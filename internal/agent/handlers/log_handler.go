package handlers

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/jingxiang-z/debug-control/internal/agent/logs"
	"github.com/jingxiang-z/debug-control/internal/agent/policy"
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
)

// LogHandler handles log streaming requests.
type LogHandler struct {
	fileTailer    *logs.FileTailer
	journalTailer *logs.JournalTailer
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
func NewLogHandler(sendCh chan *agentv1.LinkMsg, policyCache *policy.Cache, logger *slog.Logger) *LogHandler {
	return &LogHandler{
		fileTailer:    logs.NewFileTailer(policyCache, logger),
		journalTailer: logs.NewJournalTailer(policyCache, logger),
		sendCh:        sendCh,
		logger:        logger.With("handler", "log"),
		activeLogs:    make(map[string]*logContext),
	}
}

// HandleLogReq processes a log streaming request.
func (h *LogHandler) HandleLogReq(ctx context.Context, req *agentv1.LogReq) error {
	// TODO: Send ACK or NACK
	// TODO: Route to file or journal tailer
	// TODO: Track in activeLogs
	// TODO: Stream chunks
	// TODO: Send LogTrailer when done
	// TODO: Clean up from activeLogs
	_ = &commonv1.Ack{}
	_ = &commonv1.LogTrailer{}
	return nil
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

