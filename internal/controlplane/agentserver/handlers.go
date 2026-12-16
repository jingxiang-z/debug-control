package agentserver

import (
	"math"
	"time"

	srev1 "github.com/jingxiang-z/sreplane/api/v1"
	agentv1 "github.com/jingxiang-z/sreplane/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/sreplane/pkg/proto/common/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// handleIncomingMessage processes a single message received from an agent.
// The machineID is already known from gRPC metadata, so we use it for all message handling.
func (s *Server) handleIncomingMessage(msg *agentv1.LinkMsg, machineID string, peerAddr string, sendCh chan *agentv1.LinkMsg) error {
	if msg.GetStatus() != nil {
		return s.handleStatus(msg.GetStatus(), machineID, peerAddr)
	}
	// Serialize operation delivery with replacement of this machine's session.
	s.mu.RLock()
	defer s.mu.RUnlock()
	if conn := s.agents[machineID]; conn == nil || conn.sendCh != sendCh {
		return nil
	}
	switch {
	case msg.GetAck() != nil:
		return s.handleAck(msg.GetAck(), machineID)
	case msg.GetError() != nil:
		return s.handleCtrlError(msg.GetError(), machineID)
	case msg.GetExecChunk() != nil:
		return s.handleExecChunk(msg.GetExecChunk(), machineID)
	case msg.GetExecTrailer() != nil:
		return s.handleExecTrailer(msg.GetExecTrailer(), machineID)
	case msg.GetLogChunk() != nil:
		return s.handleLogChunk(msg.GetLogChunk(), machineID)
	case msg.GetLogTrailer() != nil:
		return s.handleLogTrailer(msg.GetLogTrailer(), machineID)
	default:
		s.logger.Warn("unhandled link message", "machine", machineID)
		return nil
	}
}

// handleStatus processes agent status/heartbeat messages.
func (s *Server) handleStatus(statusMsg *agentv1.Status, machineID string, peerAddr string) error {
	// Validate that the machine ID in the Status message matches the metadata
	if statusMsg.GetMachineId() != "" && statusMsg.GetMachineId() != machineID {
		s.logger.Warn("status machine ID mismatch",
			"machine", machineID,
			"status_machine", statusMsg.GetMachineId(),
			"peer", peerAddr,
		)
		// Still process it but log the discrepancy
	}

	s.logger.Info("status received",
		"machine", machineID,
		"health", statusMsg.GetHealth(),
		"uptime_s", statusMsg.GetUptimeS(),
		"audit_q", statusMsg.GetAuditQ(),
	)

	// Update connection with heartbeat information
	s.updateConnectionStatus(machineID, statusMsg)

	// Queue async status update to k8s Machine CRD
	s.queueStatusUpdate(machineID, machineStatus(statusMsg, mapHealthToPhase(statusMsg.GetHealth()), time.Now()))
	return nil
}

func machineStatus(msg *agentv1.Status, phase string, heartbeat time.Time) srev1.MachineStatus {
	timestamp := metav1.NewTime(heartbeat)
	// Agent counters are unsigned. Keep large values within the CRD's int32 range.
	return srev1.MachineStatus{
		Phase:           phase,
		LastHeartbeat:   &timestamp,
		AgentVersion:    msg.GetAgentVersion(),
		Uptime:          int32(min(msg.GetUptimeS(), math.MaxInt32)),
		AuditQueueDepth: int32(min(msg.GetAuditQ(), math.MaxInt32)),
	}
}

// mapHealthToPhase converts agent health string to Machine phase.
func mapHealthToPhase(health string) string {
	switch health {
	case "HEALTHY":
		return "Healthy"
	case "DEGRADED":
		return "Degraded"
	case "UNHEALTHY":
		return "Unhealthy"
	default:
		return "Pending"
	}
}

// handleAck processes acknowledgment messages from agents.
func (s *Server) handleAck(ack *commonv1.Ack, machineID string) error {
	s.logger.Debug("ack received",
		"machine", machineID,
		"request_id", ack.GetRequestId(),
		"ok", ack.GetOk(),
		"reason", ack.GetReason(),
	)
	if h := s.getHandler(); h != nil {
		h.HandleAgentAck(machineID, ack)
	}
	return nil
}

// handleCtrlError processes error messages from agents.
func (s *Server) handleCtrlError(ctrlErr *commonv1.CtrlError, machineID string) error {
	s.logger.Warn("agent reported error",
		"machine", machineID,
		"code", ctrlErr.GetCode().String(),
		"message", ctrlErr.GetMessage(),
	)
	if h := s.getHandler(); h != nil {
		h.HandleAgentCtrlError(machineID, ctrlErr)
	}
	return nil
}

// handleExecChunk processes command execution output chunks.
func (s *Server) handleExecChunk(chunk *commonv1.ExecChunk, machineID string) error {
	s.logger.Debug("exec chunk",
		"machine", machineID,
		"request_id", chunk.GetRequestId(),
		"stream", chunk.GetStream().String(),
		"seq", chunk.GetSeq(),
		"bytes", len(chunk.GetData()),
	)
	if h := s.getHandler(); h != nil {
		h.HandleExecChunk(machineID, chunk)
	}
	return nil
}

// handleExecTrailer processes command execution completion trailers.
func (s *Server) handleExecTrailer(trailer *commonv1.ExecTrailer, machineID string) error {
	s.logger.Info("exec trailer",
		"machine", machineID,
		"request_id", trailer.GetRequestId(),
		"exit_code", trailer.GetExitCode(),
		"note", trailer.GetNote(),
	)
	if h := s.getHandler(); h != nil {
		h.HandleExecTrailer(machineID, trailer)
	}
	return nil
}

// handleLogChunk processes log streaming chunks.
func (s *Server) handleLogChunk(chunk *commonv1.LogChunk, machineID string) error {
	s.logger.Debug("log chunk",
		"machine", machineID,
		"request_id", chunk.GetRequestId(),
		"seq", chunk.GetSeq(),
		"bytes", len(chunk.GetData()),
	)
	if h := s.getHandler(); h != nil {
		h.HandleLogChunk(machineID, chunk)
	}
	return nil
}

// handleLogTrailer processes log streaming completion trailers.
func (s *Server) handleLogTrailer(trailer *commonv1.LogTrailer, machineID string) error {
	s.logger.Info("log trailer",
		"machine", machineID,
		"request_id", trailer.GetRequestId(),
		"bytes_sent", trailer.GetBytesSent(),
		"reason", trailer.GetEndedReason(),
	)
	if h := s.getHandler(); h != nil {
		h.HandleLogTrailer(machineID, trailer)
	}
	return nil
}
