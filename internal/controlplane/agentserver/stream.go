package agentserver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"time"

	srev1 "github.com/jingxiang-z/sreplane/api/v1"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Stream handles the bidirectional gRPC stream maintained between the control plane and an agent.
// This method manages both sending and receiving messages concurrently using separate goroutines.
func (s *Server) Stream(stream agentv1.AgentService_StreamServer) error {
	streamCtx := stream.Context()
	peerAddr := peerAddress(streamCtx)
	s.logger.Info("agent stream connected", "peer", peerAddr)

	// Extract and validate machine ID from metadata immediately
	machineID, err := s.extractMachineIDFromMetadata(streamCtx)
	if err != nil {
		s.logger.Error("failed to extract machine ID from metadata", "peer", peerAddr, "err", err)
		return err
	}

	s.logger.Info("agent identified",
		"peer", peerAddr,
		"machine_id", machineID,
	)

	// Create a context for this stream that we can cancel
	ctx, cancel := context.WithCancel(streamCtx)
	defer cancel()

	// Create buffered channel for outbound messages
	sendCh := make(chan *agentv1.LinkMsg, sendChannelBufferSize)

	// Track errors from send/receive goroutines
	errCh := make(chan error, errorChannelBufferSize)

	// Pre-register the connection with machine ID from metadata
	// This ensures the agent is in the registry before any messages arrive
	s.preRegisterConnection(machineID, peerAddr, sendCh, ctx, cancel)

	// Start goroutines for bidirectional communication
	go s.runReceiveLoop(stream, machineID, peerAddr, sendCh, errCh)
	go s.runSendLoop(stream, machineID, peerAddr, sendCh, ctx, errCh)

	streamErr := s.waitForSession(ctx, machineID, sendCh, errCh, 90*time.Second)
	cancel()
	s.unregisterIfOwner(machineID, sendCh)

	s.logger.Info("agent stream closed", "peer", peerAddr, "machine", machineID, "err", streamErr)

	if streamErr != nil && !errors.Is(streamErr, context.Canceled) {
		return streamErr
	}
	return nil
}

// runReceiveLoop handles receiving messages from the agent stream.
func (s *Server) runReceiveLoop(stream agentv1.AgentService_StreamServer, machineID, peerAddr string, sendCh chan *agentv1.LinkMsg, errCh chan error) {
	for {
		msg, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) || status.Code(err) == codes.Canceled {
				s.logger.Debug("agent stream recv closed cleanly", "peer", peerAddr, "machine", machineID)
				errCh <- nil
				return
			}
			s.logger.Error("stream receive failed", "peer", peerAddr, "machine", machineID, "err", err)
			errCh <- err
			return
		}

		// Handle incoming message
		if err := s.handleIncomingMessage(msg, machineID, peerAddr, sendCh); err != nil {
			s.logger.Error("failed to handle incoming message", "peer", peerAddr, "machine", machineID, "err", err)
			errCh <- err
			return
		}
	}
}

// runSendLoop handles sending messages to the agent stream.
func (s *Server) runSendLoop(stream agentv1.AgentService_StreamServer, machineID, peerAddr string, sendCh chan *agentv1.LinkMsg, ctx context.Context, errCh chan error) {
	for {
		select {
		case <-ctx.Done():
			s.logger.Debug("agent stream send context cancelled", "peer", peerAddr, "machine", machineID)
			errCh <- ctx.Err()
			return
		case msg := <-sendCh:
			if msg == nil {
				continue
			}
			if err := stream.Send(msg); err != nil {
				s.logger.Error("stream send failed", "peer", peerAddr, "machine", machineID, "err", err)
				errCh <- err
				return
			}
		}
	}
}

// extractMachineIDFromMetadata extracts and validates machine ID from gRPC metadata.
func (s *Server) extractMachineIDFromMetadata(ctx context.Context) (string, error) {
	// Extract metadata from incoming context
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", status.Error(codes.InvalidArgument, "no metadata provided")
	}

	// Get machine-id header
	machineIDs := md.Get("machine-id")
	if len(machineIDs) == 0 {
		return "", status.Error(codes.InvalidArgument, "machine-id required in metadata")
	}

	machineID := machineIDs[0]

	// Validate machine ID format
	if err := validateMachineID(machineID); err != nil {
		return "", status.Errorf(codes.InvalidArgument, "invalid machine-id: %v", err)
	}

	return machineID, nil
}

// validateMachineID checks if a machine ID is valid.
func validateMachineID(machineID string) error {
	if machineID == "" {
		return fmt.Errorf("machine-id cannot be empty")
	}

	// systemd machine-id format: 32 hex characters
	// Example: a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6
	matched, err := regexp.MatchString("^[a-f0-9]{32}$", machineID)
	if err != nil {
		return err
	}

	if !matched {
		return fmt.Errorf("machine-id must be 32 hex characters (systemd format)")
	}

	return nil
}

func newPendingMachineStatus() srev1.MachineStatus {
	return srev1.MachineStatus{
		Phase: "Pending",
	}
}

func newOfflineMachineStatus(lastStatus *agentv1.Status, lastHeartbeat time.Time) srev1.MachineStatus {
	if lastHeartbeat.IsZero() {
		lastHeartbeat = time.Now()
	}

	return machineStatus(lastStatus, "Offline", lastHeartbeat)
}

// Check the last heartbeat on expiry so busy operation streams cannot hide a stale agent.
func (s *Server) waitForSession(ctx context.Context, machine string, ch chan *agentv1.LinkMsg, errs <-chan error, timeout time.Duration) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case err := <-errs:
			return err
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			s.mu.RLock()
			conn := s.agents[machine]
			if conn == nil || conn.sendCh != ch {
				s.mu.RUnlock()
				return context.Canceled
			}
			last := conn.lastStatusAt
			s.mu.RUnlock()
			remaining := timeout - time.Since(last)
			if remaining <= 0 {
				return status.Error(codes.DeadlineExceeded, "agent heartbeat expired")
			}
			timer.Reset(remaining)
		}
	}
}
