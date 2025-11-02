package handlers

import (
	"log/slog"

	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
)

// CancelHandler handles cancellation requests.
type CancelHandler struct {
	execHandler *ExecHandler
	logHandler  *LogHandler
	logger      *slog.Logger
}

// NewCancelHandler creates a new cancellation handler.
func NewCancelHandler(execHandler *ExecHandler, logHandler *LogHandler, logger *slog.Logger) *CancelHandler {
	return &CancelHandler{
		execHandler: execHandler,
		logHandler:  logHandler,
		logger:      logger.With("handler", "cancel"),
	}
}

// HandleCancelReq processes a cancellation request.
func (h *CancelHandler) HandleCancelReq(req *agentv1.CancelReq) error {
	requestID := req.GetRequestId()
	
	if requestID == "" {
		h.logger.Warn("received cancel request with empty request_id")
		return nil
	}

	h.logger.Info("processing cancel request", "request_id", requestID)

	// Try to cancel from exec handler
	if err := h.execHandler.CancelExec(requestID); err == nil {
		h.logger.Info("successfully cancelled execution", "request_id", requestID)
		return nil
	}

	// Try to cancel from log handler
	if err := h.logHandler.CancelLog(requestID); err == nil {
		h.logger.Info("successfully cancelled log stream", "request_id", requestID)
		return nil
	}

	// Not found in either handler
	h.logger.Warn("cancel request for unknown request_id", "request_id", requestID)
	return nil // Don't return error - just log it
}
