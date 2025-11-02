package agentserver

import (
	"context"
	"log/slog"
	"sync"
	"time"

	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"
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
	// DefaultPolicy is the policy pushed to agents when they connect or have stale revisions.
	// If unset, a conservative deny-all policy is used.
	DefaultPolicy *agentv1.PolicyUpdate

	// Logger provides structured logs for server events. If nil, slog.Default() is used.
	Logger *slog.Logger
}

// Server implements the agent.v1.DebugControlService gRPC service.
type Server struct {
	agentv1.UnimplementedDebugControlServiceServer

	logger        *slog.Logger
	defaultPolicy *agentv1.PolicyUpdate

	mu     sync.RWMutex
	agents map[string]*agentConnection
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

	policy := cfg.DefaultPolicy
	if policy == nil {
		// A conservative default that keeps the system sealed until a policy controller
		// pushes an explicit update.
		policy = &agentv1.PolicyUpdate{
			Revision:     "bootstrap-deny-all",
			DenyAll:      true,
			MaxExecSec:   0,
			MaxExecBytes: 0,
			MaxLogBytes:  0,
		}
	}

	return &Server{
		logger:        logger.With("component", "agentserver"),
		defaultPolicy: clonePolicyUpdate(policy),
		agents:        make(map[string]*agentConnection),
	}
}

// cloneStatus creates a deep copy of a status message.
func cloneStatus(in *agentv1.Status) *agentv1.Status {
	if in == nil {
		return nil
	}

	cloned := proto.Clone(in)
	statusMsg, ok := cloned.(*agentv1.Status)
	if !ok {
		return nil
	}
	return statusMsg
}

// peerAddress extracts the peer address from a context.
func peerAddress(ctx context.Context) string {
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		return p.Addr.String()
	}
	return "unknown"
}
