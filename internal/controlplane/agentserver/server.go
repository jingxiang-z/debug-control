package agentserver

import (
	"context"
	"log/slog"
	"sync"
	"time"

	srev1 "github.com/jingxiang-z/sreplane/api/v1"
	"github.com/jingxiang-z/sreplane/internal/controlplane/k8sclient"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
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

	// statusUpdateChannelBuffer is the buffer for async status updates to k8s
	statusUpdateChannelBuffer = 50
)

// Config configures the SRE Plane gRPC server.
type Config struct {
	// Logger provides structured logs for server events. If nil, slog.Default() is used.
	Logger *slog.Logger

	// MachineClient is used to update Machine CRD status on heartbeats.
	// If nil, status updates to k8s will be skipped.
	MachineClient k8sclient.MachineClient
}

// MessageHandler receives events emitted by connected agents.
type MessageHandler interface {
	HandleAuditReplay(string, *agentv1.AuditReplay, Session)
	HandleAgentAck(machineID string, ack *agentv1.Ack)
	HandleAgentCtrlError(machineID string, ctrlErr *agentv1.CtrlError)
	HandleExecChunk(machineID string, chunk *agentv1.ExecChunk)
	HandleExecResult(machineID string, outcome *agentv1.ExecResult)
	HandleLogChunk(machineID string, chunk *agentv1.LogChunk)
	HandleLogResult(machineID string, outcome *agentv1.LogResult)
}

// Server implements the agent.v1.AgentService gRPC service.
type Server struct {
	agentv1.UnimplementedAgentServiceServer

	logger        *slog.Logger
	machineClient k8sclient.MachineClient

	mu     sync.RWMutex
	agents map[string]*agentConnection

	handlerMu sync.RWMutex
	handler   MessageHandler

	// Status update queue for async k8s updates
	statusUpdateCh chan statusUpdate
	statusUpdateWg sync.WaitGroup
	shutdownCtx    context.Context
	shutdownCancel context.CancelFunc
	shutdownOnce   sync.Once
}

// statusUpdate represents a pending Machine CRD status update.
type statusUpdate struct {
	machineID string
	status    srev1.MachineStatus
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

	shutdownCtx, shutdownCancel := context.WithCancel(context.Background())

	s := &Server{
		logger:         logger.With("component", "agentserver"),
		machineClient:  cfg.MachineClient,
		agents:         make(map[string]*agentConnection),
		statusUpdateCh: make(chan statusUpdate, statusUpdateChannelBuffer),
		shutdownCtx:    shutdownCtx,
		shutdownCancel: shutdownCancel,
	}

	// Start background worker for async k8s status updates
	if cfg.MachineClient != nil {
		s.statusUpdateWg.Add(1)
		go s.statusUpdateWorker(s.statusUpdateCh)
	}

	return s
}

// Shutdown gracefully stops the server and waits for pending status updates.
func (s *Server) Shutdown() {
	s.shutdownOnce.Do(func() {
		s.mu.Lock()
		close(s.statusUpdateCh)
		s.statusUpdateCh = nil
		s.mu.Unlock()
		s.statusUpdateWg.Wait()
		s.shutdownCancel()
		s.logger.Info("agent server shutdown complete")
	})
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

// statusUpdateWorker processes async Machine CRD status updates.
// This runs in a background goroutine to avoid blocking agent heartbeat processing.
func (s *Server) statusUpdateWorker(updates <-chan statusUpdate) {
	defer s.statusUpdateWg.Done()

	s.logger.Info("status update worker started")

	for update := range updates {
		// Use a timeout context for each update
		ctx, cancel := context.WithTimeout(s.shutdownCtx, 5*time.Second)

		err := s.machineClient.UpdateStatus(ctx, update.machineID, update.status)
		if err != nil {
			s.logger.Error("failed to update machine status in k8s",
				"machine", update.machineID,
				"phase", update.status.Phase,
				"error", err,
			)
		} else {
			s.logger.Debug("updated machine status in k8s",
				"machine", update.machineID,
				"phase", update.status.Phase,
			)
		}

		cancel()
	}

	s.logger.Info("status update worker stopped")
}

// queueStatusUpdate enqueues a Machine CRD status update.
// This is non-blocking; if the queue is full, the update is dropped.
func (s *Server) queueStatusUpdate(machineID string, status srev1.MachineStatus) {
	if s.machineClient == nil {
		return // k8s integration disabled
	}

	select {
	case s.statusUpdateCh <- statusUpdate{machineID: machineID, status: status}:
		// Successfully queued
	default:
		s.logger.Warn("status update queue full, dropping update", "machine", machineID)
	}
}
