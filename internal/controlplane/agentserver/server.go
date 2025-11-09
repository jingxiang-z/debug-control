package agentserver

import (
	"context"
	"log/slog"
	"sync"
	"time"

	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
	"google.golang.org/grpc/peer"
)

// Constants for configuration
const (
	// sendChannelBufferSize is the buffer size for outbound message channels
	sendChannelBufferSize = 100

	// sendTimeout is the maximum time to wait when sending to an agent
	sendTimeout = 5 * time.Second

	// errorChannelBufferSize is the buffer for stream error channels
	errorChannelBufferSize = 2
)

// Config configures the DebugControl gRPC server.
type Config struct {
	// Logger provides structured logs for server events. If nil, slog.Default() is used.
	Logger *slog.Logger
}

// MessageHandler receives events emitted by connected agents.
type MessageHandler interface {
	HandleAgentAck(machineID string, ack *commonv1.Ack)
	HandleAgentCtrlError(machineID string, ctrlErr *commonv1.CtrlError)
	HandleExecChunk(machineID string, chunk *commonv1.ExecChunk)
	HandleExecTrailer(machineID string, trailer *commonv1.ExecTrailer)
	HandleLogChunk(machineID string, chunk *commonv1.LogChunk)
	HandleLogTrailer(machineID string, trailer *commonv1.LogTrailer)
}

// Server implements the agent.v1.DebugControlService gRPC service.
type Server struct {
	agentv1.UnimplementedDebugControlServiceServer

	logger *slog.Logger

	mu     sync.RWMutex
	agents map[string]*agentConnection

	handlerMu sync.RWMutex
	handler   MessageHandler
}

// agentConnection represents a connected agent stream.
type agentConnection struct {
	machine      string
	peerAddress  string
	connectedAt  time.Time
	lastStatus   *agentv1.Status
	lastStatusAt time.Time

	// Bidirectional messaging support
	sendCh chan *agentv1.LinkMsg // Outbound message queue
	ctx    context.Context       // Stream context for cancellation
	cancel context.CancelFunc    // Cancel function to stop stream
}

// New constructs a Server with the provided configuration.
func New(cfg Config) *Server {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	return &Server{
		logger: logger.With("component", "agentserver"),
		agents: make(map[string]*agentConnection),
	}
}

// peerAddress extracts the peer address from a context.
func peerAddress(ctx context.Context) string {
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		return p.Addr.String()
	}
	return "unknown"
}

// SetMessageHandler sets the handler that receives agent events.
func (s *Server) SetMessageHandler(handler MessageHandler) {
	s.handlerMu.Lock()
	defer s.handlerMu.Unlock()
	s.handler = handler
}

func (s *Server) getHandler() MessageHandler {
	s.handlerMu.RLock()
	defer s.handlerMu.RUnlock()
	return s.handler
}
