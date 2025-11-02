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
	// TODO: Try to cancel from execHandler.activeExecs
	// TODO: Try to cancel from logHandler.activeLogs
	// TODO: Return error if request_id not found
	return nil
}
