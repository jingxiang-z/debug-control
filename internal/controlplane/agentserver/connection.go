package agentserver

import (
	"context"
	"errors"
	"time"

	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var ErrNotConnected = errors.New("agent not connected")

// SendToAgent sends a message to a specific agent by machine name.
// Returns an error if the agent is not connected or the send fails.
func (s *Server) SendToAgent(machine string, msg *agentv1.LinkMsg) error {
	if msg == nil {
		return status.Error(codes.InvalidArgument, "message cannot be nil")
	}

	session, err := s.Session(machine)
	if err != nil {
		return status.Errorf(codes.NotFound, "agent %q is not connected", machine)
	}
	return session.Send(context.Background(), msg)
}

// Session pins dispatch and subsequent cancellation to the same agent connection.
type Session interface {
	Context() context.Context
	Send(context.Context, *agentv1.LinkMsg) error
}

func (s *Server) Session(machine string) (Session, error) {
	s.mu.RLock()
	conn, ok := s.agents[machine]
	s.mu.RUnlock()

	if !ok {
		return nil, ErrNotConnected
	}

	return conn, nil
}

func (conn *agentConnection) Context() context.Context { return conn.ctx }

func (conn *agentConnection) Send(ctx context.Context, msg *agentv1.LinkMsg) error {
	machine := conn.machine
	if conn.ctx.Err() != nil {
		return status.Error(codes.Unavailable, "agent disconnected")
	}
	// Try to send with timeout to avoid blocking indefinitely
	select {
	case <-ctx.Done():
		return ctx.Err()
	case conn.sendCh <- msg:
		return nil
	case <-conn.ctx.Done():
		return status.Errorf(codes.Unavailable, "agent %q connection closed", machine)
	case <-time.After(sendTimeout):
		return status.Errorf(codes.DeadlineExceeded, "timeout sending to agent %q (send queue full)", machine)
	}
}

// SendToAgentNonBlocking attempts to send a message to an agent without blocking.
// Returns false if the send channel is full or agent is disconnected.
func (s *Server) SendToAgentNonBlocking(machine string, msg *agentv1.LinkMsg) bool {
	if msg == nil {
		return false
	}

	s.mu.RLock()
	conn, ok := s.agents[machine]
	s.mu.RUnlock()

	if !ok {
		return false
	}

	select {
	case conn.sendCh <- msg:
		return true
	default:
		s.logger.Warn("send channel full, dropping message", "machine", machine)
		return false
	}
}

// AgentsSnapshot returns a snapshot of connected agents. Primarily used by tests or diagnostics.
func (s *Server) AgentsSnapshot() []AgentInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()

	snapshot := make([]AgentInfo, 0, len(s.agents))
	for _, conn := range s.agents {
		snapshot = append(snapshot, AgentInfo{
			Machine:      conn.machine,
			PeerAddress:  conn.peerAddress,
			ConnectedAt:  conn.connectedAt,
			LastStatusAt: conn.lastStatusAt,
			LastStatus:   conn.lastStatus,
		})
	}

	return snapshot
}

// AgentInfo represents the state of a connected agent stream.
type AgentInfo struct {
	Machine      string
	PeerAddress  string
	ConnectedAt  time.Time
	LastStatusAt time.Time
	LastStatus   *agentv1.Status
}

// preRegisterConnection registers an agent connection immediately when the stream is established,
// using the machine ID from gRPC metadata. This ensures the agent is in the registry before
// any messages are processed.
func (s *Server) preRegisterConnection(machineID string, peerAddr string, sendCh chan *agentv1.LinkMsg, ctx context.Context, cancel context.CancelFunc) {
	s.mu.Lock()
	defer s.mu.Unlock()

	conn, ok := s.agents[machineID]
	if ok {
		// Agent is reconnecting - close the old connection
		s.logger.Warn("agent reconnecting, closing old stream", "machine", machineID, "peer", peerAddr)
		if conn.cancel != nil {
			conn.cancel() // This will close the old stream
		}
	}

	// Create or replace connection
	s.agents[machineID] = &agentConnection{
		machine:      machineID,
		peerAddress:  peerAddr,
		connectedAt:  time.Now(),
		sendCh:       sendCh,
		ctx:          ctx,
		cancel:       cancel,
		lastStatus:   nil, // Will be updated when first Status message arrives
		lastStatusAt: time.Time{},
	}

	s.logger.Info("agent registered", "machine", machineID, "peer", peerAddr)
}

// updateConnectionStatus updates the agent's status information when a Status message is received.
// This serves as the heartbeat mechanism.
func (s *Server) updateConnectionStatus(machineID string, statusMsg *agentv1.Status) {
	if statusMsg == nil {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	conn, ok := s.agents[machineID]
	if !ok {
		// This shouldn't happen since we pre-register, but handle it gracefully
		s.logger.Warn("received status for unregistered agent", "machine", machineID)
		return
	}

	conn.lastStatus = statusMsg
	conn.lastStatusAt = time.Now()
}

// unregisterIfOwner only unregisters the agent if the provided sendCh matches
// the currently registered connection. It returns the last reported status and
// heartbeat timestamp when the unregister succeeds so callers can react (e.g.,
// by updating the Machine CR status).
func (s *Server) unregisterIfOwner(machineID string, sendCh chan *agentv1.LinkMsg) (*agentv1.Status, time.Time, bool) {
	if machineID == "" {
		return nil, time.Time{}, false
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	conn, ok := s.agents[machineID]
	if ok && conn.sendCh == sendCh {
		// This stream still owns the connection - safe to unregister
		if conn.cancel != nil {
			conn.cancel()
		}
		delete(s.agents, machineID)
		s.logger.Info("agent unregistered", "machine", machineID)
		return conn.lastStatus, conn.lastStatusAt, true
	} else if ok {
		// Connection has been replaced by a newer stream
		s.logger.Debug("skipping unregister - connection replaced", "machine", machineID)
	}

	return nil, time.Time{}, false
}

// unregister removes an agent from the registry (used for forced cleanup)
func (s *Server) unregister(machine string) {
	if machine == "" {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	conn, ok := s.agents[machine]
	if ok {
		// Cancel the connection context to stop any pending operations
		if conn.cancel != nil {
			conn.cancel()
		}
		delete(s.agents, machine)
		s.logger.Info("agent unregistered", "machine", machine)
	}
}
