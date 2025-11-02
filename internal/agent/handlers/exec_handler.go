package handlers

import (
	"context"
	"log/slog"
	"sync"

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
	ctx    context.Context
	cancel context.CancelFunc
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
	// TODO: Validate request
	// TODO: Send ACK or NACK
	// TODO: Track in activeExecs
	// TODO: Execute in goroutine
	// TODO: Stream chunks
	// TODO: Send ExecTrailer when done
	// TODO: Clean up from activeExecs
	_ = &commonv1.Ack{}
	_ = &commonv1.ExecTrailer{}
	return nil
}

// CancelExec cancels a running execution.
func (h *ExecHandler) CancelExec(requestID string) error {
	// TODO: Lookup in activeExecs
	// TODO: Cancel context (triggers SIGTERM -> wait -> SIGKILL)
	// TODO: Track time-to-kill
	return nil
}
