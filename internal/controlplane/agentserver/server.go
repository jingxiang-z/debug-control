package agentserver

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"time"

	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Config configures the DebugControl gRPC server.
type Config struct {
	// DefaultPolicy is the policy snapshot returned when an agent calls GetPolicy.
	// If unset, a conservative deny-all policy is used.
	DefaultPolicy *agentv1.PolicySnapshot

	// Logger provides structured logs for server events. If nil, slog.Default() is used.
	Logger *slog.Logger
}

// Server implements the agent.v1.DebugControlService gRPC service.
type Server struct {
	agentv1.UnimplementedDebugControlServiceServer

	logger        *slog.Logger
	defaultPolicy *agentv1.PolicySnapshot

	mu     sync.RWMutex
	agents map[string]*agentConnection
}

type agentConnection struct {
	machine      string
	peerAddress  string
	connectedAt  time.Time
	lastStatus   *agentv1.Status
	lastStatusAt time.Time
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
		// pushes an explicit snapshot.
		policy = &agentv1.PolicySnapshot{
			Revision:     "bootstrap-deny-all",
			DenyAll:      true,
			MaxExecSec:   0,
			MaxExecBytes: 0,
			MaxLogBytes:  0,
		}
	}

	return &Server{
		logger:        logger.With("component", "agentgrpc"),
		defaultPolicy: clonePolicy(policy),
		agents:        make(map[string]*agentConnection),
	}
}

// Stream handles the bidirectional gRPC stream maintained between the control plane and an agent.
func (s *Server) Stream(stream agentv1.DebugControlService_StreamServer) error {
	ctx := stream.Context()
	peerAddr := peerAddress(ctx)
	s.logger.Info("agent stream connected", "peer", peerAddr)

	defer func(start time.Time) {
		s.logger.Info("agent stream closed", "peer", peerAddr, "duration_sec", time.Since(start).Seconds())
	}(time.Now())

	var machine string

	for {
		msg, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) || status.Code(err) == codes.Canceled {
				s.unregister(machine)
				return nil
			}

			s.logger.Error("stream receive failed", "peer", peerAddr, "err", err)
			s.unregister(machine)
			return err
		}

		switch {
		case msg.GetPing() != nil:
			ping := msg.GetPing()
			s.logger.Debug("received ping", "peer", peerAddr, "nonce", ping.GetNonce())
			if err := stream.Send(&agentv1.LinkMsg{
				Kind: &agentv1.LinkMsg_Pong{
					Pong: &commonv1.Pong{Nonce: ping.GetNonce()},
				},
			}); err != nil {
				s.logger.Error("failed to send pong", "peer", peerAddr, "err", err)
				s.unregister(machine)
				return err
			}
		case msg.GetStatus() != nil:
			statusMsg := cloneStatus(msg.GetStatus())
			if statusMsg.GetMachine() != "" && machine == "" {
				machine = statusMsg.GetMachine()
			}
			s.logger.Info("status received",
				"machine", statusMsg.GetMachine(),
				"health", statusMsg.GetHealth(),
				"policy_rev", statusMsg.GetPolicyRev(),
			)
			s.upsertConnection(statusMsg, peerAddr)
		case msg.GetAck() != nil:
			ack := msg.GetAck()
			s.logger.Debug("ack received",
				"machine", machine,
				"request_id", ack.GetRequestId(),
				"ok", ack.GetOk(),
				"reason", ack.GetReason(),
			)
		case msg.GetError() != nil:
			ctrlErr := msg.GetError()
			s.logger.Warn("agent reported error",
				"machine", machine,
				"code", ctrlErr.GetCode().String(),
				"message", ctrlErr.GetMessage(),
			)
		case msg.GetExecChunk() != nil:
			chunk := msg.GetExecChunk()
			s.logger.Debug("exec chunk",
				"machine", machine,
				"request_id", chunk.GetRequestId(),
				"stream", chunk.GetStream().String(),
				"seq", chunk.GetSeq(),
				"bytes", len(chunk.GetData()),
			)
		case msg.GetExecTrailer() != nil:
			trailer := msg.GetExecTrailer()
			s.logger.Info("exec trailer",
				"machine", machine,
				"request_id", trailer.GetRequestId(),
				"exit_code", trailer.GetExitCode(),
				"note", trailer.GetNote(),
			)
		case msg.GetLogChunk() != nil:
			chunk := msg.GetLogChunk()
			s.logger.Debug("log chunk",
				"machine", machine,
				"request_id", chunk.GetRequestId(),
				"seq", chunk.GetSeq(),
				"bytes", len(chunk.GetData()),
			)
		case msg.GetLogTrailer() != nil:
			trailer := msg.GetLogTrailer()
			s.logger.Info("log trailer",
				"machine", machine,
				"request_id", trailer.GetRequestId(),
				"bytes_sent", trailer.GetBytesSent(),
				"reason", trailer.GetEndedReason(),
			)
		default:
			s.logger.Warn("unhandled link message", "machine", machine)
		}
	}
}

// GetPolicy returns the current policy snapshot for an agent.
func (s *Server) GetPolicy(ctx context.Context, req *agentv1.PolicyGetReq) (*agentv1.PolicySnapshot, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request must not be nil")
	}

	s.logger.Debug("policy requested", "have_rev", req.GetHaveRev())

	s.mu.RLock()
	defer s.mu.RUnlock()

	return clonePolicy(s.defaultPolicy), nil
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
			LastStatus:   cloneStatus(conn.lastStatus),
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

func (s *Server) upsertConnection(statusMsg *agentv1.Status, peerAddr string) {
	if statusMsg == nil {
		return
	}

	machine := statusMsg.GetMachine()
	if machine == "" {
		machine = "unknown"
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	conn, ok := s.agents[machine]
	if !ok {
		conn = &agentConnection{
			machine:     machine,
			peerAddress: peerAddr,
			connectedAt: time.Now(),
		}
		s.agents[machine] = conn
		s.logger.Info("agent registered", "machine", machine, "peer", peerAddr)
	}

	conn.peerAddress = peerAddr
	conn.lastStatus = cloneStatus(statusMsg)
	conn.lastStatusAt = time.Now()
}

func (s *Server) unregister(machine string) {
	if machine == "" {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.agents, machine)
	s.logger.Info("agent unregistered", "machine", machine)
}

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

func clonePolicy(in *agentv1.PolicySnapshot) *agentv1.PolicySnapshot {
	if in == nil {
		return nil
	}

	cloned := proto.Clone(in)
	policy, ok := cloned.(*agentv1.PolicySnapshot)
	if !ok {
		return nil
	}
	return policy
}

func peerAddress(ctx context.Context) string {
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		return p.Addr.String()
	}
	return "unknown"
}
