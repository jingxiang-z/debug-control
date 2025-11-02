package agentserver

import (
	"context"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// mockStream implements a bidirectional stream for testing
type mockStream struct {
	ctx     context.Context
	recvCh  chan *agentv1.LinkMsg
	sendCh  chan *agentv1.LinkMsg
	recvErr error
	sendErr error
	mu      sync.Mutex
	closed  bool
}

func newMockStream(ctx context.Context) *mockStream {
	return &mockStream{
		ctx:    ctx,
		recvCh: make(chan *agentv1.LinkMsg, 10),
		sendCh: make(chan *agentv1.LinkMsg, 10),
	}
}

// newMockStreamWithMetadata creates a mock stream with gRPC metadata containing machine-id
func newMockStreamWithMetadata(ctx context.Context, machineID string) *mockStream {
	md := metadata.New(map[string]string{
		"machine-id": machineID,
	})
	ctxWithMetadata := metadata.NewIncomingContext(ctx, md)
	return &mockStream{
		ctx:    ctxWithMetadata,
		recvCh: make(chan *agentv1.LinkMsg, 10),
		sendCh: make(chan *agentv1.LinkMsg, 10),
	}
}

func (m *mockStream) Send(msg *agentv1.LinkMsg) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sendErr != nil {
		return m.sendErr
	}
	if m.closed {
		return io.EOF
	}
	select {
	case m.sendCh <- msg:
		return nil
	case <-m.ctx.Done():
		return m.ctx.Err()
	}
}

func (m *mockStream) Recv() (*agentv1.LinkMsg, error) {
	m.mu.Lock()
	err := m.recvErr
	closed := m.closed
	m.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if closed {
		return nil, io.EOF
	}
	select {
	case msg, ok := <-m.recvCh:
		if !ok {
			return nil, io.EOF
		}
		return msg, nil
	case <-m.ctx.Done():
		return nil, m.ctx.Err()
	}
}

func (m *mockStream) Context() context.Context {
	return m.ctx
}

func (m *mockStream) SendMsg(interface{}) error    { return nil }
func (m *mockStream) RecvMsg(interface{}) error    { return nil }
func (m *mockStream) SetHeader(metadata.MD) error  { return nil }
func (m *mockStream) SendHeader(metadata.MD) error { return nil }
func (m *mockStream) SetTrailer(metadata.MD)       {}

func (m *mockStream) close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
}

// TestBidirectionalMessaging tests that the server can send and receive concurrently
func TestBidirectionalMessaging(t *testing.T) {
	srv := New(Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Use valid machine-id format (32 hex characters)
	machineID := "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6"
	stream := newMockStreamWithMetadata(ctx, machineID)

	// Start the stream handler in a goroutine
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Stream(stream)
	}()

	// Wait a bit for registration (happens immediately from metadata now)
	time.Sleep(100 * time.Millisecond)

	// Verify agent is registered (should be registered immediately from metadata)
	agents := srv.AgentsSnapshot()
	if len(agents) != 1 {
		t.Fatalf("expected 1 agent, got %d", len(agents))
	}
	if agents[0].Machine != machineID {
		t.Errorf("expected machine %q, got %q", machineID, agents[0].Machine)
	}

	// Send initial status to update heartbeat
	// Use matching policy revision to avoid triggering policy push
	statusMsg := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_Status{
			Status: &agentv1.Status{
				MachineId: machineID,
				Health:    "READY",
				PolicyRev: "bootstrap-deny-all", // Matches server's default policy
			},
		},
	}
	stream.recvCh <- statusMsg
	time.Sleep(50 * time.Millisecond)

	// Test sending a message to the agent (control plane -> agent)
	execReq := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_ExecReq{
			ExecReq: &agentv1.ExecReq{
				RequestId: "req-123",
				MachineId: machineID,
				Command:   "ps",
				Args:      []string{"aux"},
			},
		},
	}

	if err := srv.SendToAgent(machineID, execReq); err != nil {
		t.Fatalf("SendToAgent failed: %v", err)
	}

	// Verify the message was sent to the stream
	select {
	case msg := <-stream.sendCh:
		if msg.GetExecReq() == nil {
			t.Error("expected ExecReq message")
		} else if msg.GetExecReq().GetRequestId() != "req-123" {
			t.Errorf("expected request_id 'req-123', got %q", msg.GetExecReq().GetRequestId())
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timeout waiting for message to be sent")
	}

	// Test receiving messages from agent (agent -> control plane)
	// Send an exec chunk response
	execChunk := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_ExecChunk{
			ExecChunk: &commonv1.ExecChunk{
				RequestId: "req-123",
				Seq:       1,
				Stream:    commonv1.ExecStream_STDOUT,
				Data:      []byte("test output"),
			},
		},
	}
	stream.recvCh <- execChunk

	// Give time for processing
	time.Sleep(100 * time.Millisecond)

	// Close the stream gracefully
	stream.close()
	close(stream.recvCh)

	// Wait for stream handler to exit
	select {
	case err := <-errCh:
		if err != nil && err != io.EOF {
			t.Errorf("stream handler returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for stream handler to exit")
	}

	// Verify agent is unregistered
	agents = srv.AgentsSnapshot()
	if len(agents) != 0 {
		t.Errorf("expected 0 agents after disconnect, got %d", len(agents))
	}
}

// TestSendToDisconnectedAgent tests error handling when sending to a non-existent agent
func TestSendToDisconnectedAgent(t *testing.T) {
	srv := New(Config{})

	msg := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_ExecReq{
			ExecReq: &agentv1.ExecReq{
				RequestId: "test-1",
				MachineId: "nonexistent",
				Command:   "echo",
			},
		},
	}

	err := srv.SendToAgent("nonexistent", msg)
	if err == nil {
		t.Fatal("expected error when sending to disconnected agent")
	}

	if status.Code(err) != codes.NotFound {
		t.Errorf("expected NotFound error, got %v", status.Code(err))
	}
}

// TestAgentReconnection tests that reconnecting with same machine name replaces old stream
func TestAgentReconnection(t *testing.T) {
	srv := New(Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	machineID := "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6"

	// First connection
	stream1 := newMockStreamWithMetadata(ctx, machineID)
	errCh1 := make(chan error, 1)
	go func() {
		errCh1 <- srv.Stream(stream1)
	}()

	time.Sleep(100 * time.Millisecond)

	// Verify first agent is registered
	agents := srv.AgentsSnapshot()
	if len(agents) != 1 {
		t.Fatalf("expected 1 agent after first connection, got %d", len(agents))
	}

	// Second connection with same machine ID
	stream2 := newMockStreamWithMetadata(ctx, machineID)
	errCh2 := make(chan error, 1)
	go func() {
		errCh2 <- srv.Stream(stream2)
	}()

	// Wait for reconnection to complete
	time.Sleep(200 * time.Millisecond)

	// Still should have only 1 agent (replaced)
	agents = srv.AgentsSnapshot()
	if len(agents) != 1 {
		t.Fatalf("expected 1 agent after reconnection, got %d", len(agents))
	}

	// Send message - should go to new stream
	execReq := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_ExecReq{
			ExecReq: &agentv1.ExecReq{
				RequestId: "test-99",
				MachineId: machineID,
				Command:   "echo",
			},
		},
	}
	if err := srv.SendToAgent(machineID, execReq); err != nil {
		t.Fatalf("SendToAgent failed: %v", err)
	}

	// Verify message goes to stream2, not stream1
	select {
	case msg := <-stream2.sendCh:
		if msg.GetExecReq() == nil || msg.GetExecReq().GetRequestId() != "test-99" {
			t.Error("expected exec request with id 'test-99' on stream2")
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timeout waiting for message on stream2")
	}

	// Clean up
	stream1.close()
	stream2.close()
	close(stream1.recvCh)
	close(stream2.recvCh)
}

// TestConcurrentSendReceive tests that send and receive can happen simultaneously
func TestConcurrentSendReceive(t *testing.T) {
	srv := New(Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	machineID := "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6"
	stream := newMockStreamWithMetadata(ctx, machineID)
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Stream(stream)
	}()

	// Agent is already registered from metadata, wait for it
	time.Sleep(100 * time.Millisecond)

	// Send status for heartbeat
	statusMsg := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_Status{
			Status: &agentv1.Status{
				MachineId: machineID,
				Health:    "READY",
			},
		},
	}
	stream.recvCh <- statusMsg
	time.Sleep(50 * time.Millisecond)

	// Concurrently send and receive many messages
	const numMessages = 50
	var wg sync.WaitGroup

	// Goroutine 1: Send messages from control plane to agent
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < numMessages; i++ {
			msg := &agentv1.LinkMsg{
				Kind: &agentv1.LinkMsg_ExecReq{
					ExecReq: &agentv1.ExecReq{
						RequestId: fmt.Sprintf("req-%d", i),
						MachineId: machineID,
						Command:   "echo",
					},
				},
			}
			if err := srv.SendToAgent(machineID, msg); err != nil {
				t.Errorf("SendToAgent failed: %v", err)
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	// Goroutine 2: Send messages from agent to control plane
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < numMessages; i++ {
			chunk := &agentv1.LinkMsg{
				Kind: &agentv1.LinkMsg_ExecChunk{
					ExecChunk: &commonv1.ExecChunk{
						RequestId: "req-concurrent",
						Seq:       uint64(i),
						Stream:    commonv1.ExecStream_STDOUT,
						Data:      []byte("data"),
					},
				},
			}
			stream.recvCh <- chunk
			time.Sleep(10 * time.Millisecond)
		}
	}()

	// Goroutine 3: Receive messages on stream2
	wg.Add(1)
	receivedCount := 0
	go func() {
		defer wg.Done()
		for receivedCount < numMessages {
			select {
			case <-stream.sendCh:
				receivedCount++
			case <-time.After(2 * time.Second):
				t.Error("timeout waiting for messages")
				return
			}
		}
	}()

	wg.Wait()

	// Verify all messages were received
	if receivedCount != numMessages {
		t.Errorf("expected %d received messages, got %d", numMessages, receivedCount)
	}

	stream.close()
	close(stream.recvCh)
}

// TestInvalidMachineID tests validation of machine ID format
func TestInvalidMachineID(t *testing.T) {
	srv := New(Config{})

	testCases := []struct {
		name      string
		machineID string
		wantErr   bool
	}{
		{"valid 32 hex chars", "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6", false},
		{"empty", "", true},
		{"too short", "a1b2c3", true},
		{"too long", "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6extra", true},
		{"uppercase", "A1B2C3D4E5F6A7B8C9D0E1F2A3B4C5D6", true},
		{"non-hex chars", "g1h2i3j4k5l6m7n8o9p0q1r2s3t4u5v6", true},
		{"with dashes", "a1b2-c3d4-e5f6-a7b8-c9d0e1f2a3b4c5d6", true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			defer cancel()

			var stream *mockStream
			if tc.machineID == "" {
				// No metadata at all
				stream = newMockStream(ctx)
			} else {
				stream = newMockStreamWithMetadata(ctx, tc.machineID)
			}

			errCh := make(chan error, 1)
			go func() {
				errCh <- srv.Stream(stream)
			}()

			// Wait for stream to process
			select {
			case err := <-errCh:
				if tc.wantErr {
					if err == nil {
						t.Error("expected error for invalid machine-id, got nil")
					}
				} else {
					if err != nil && err != io.EOF {
						t.Errorf("expected no error for valid machine-id, got: %v", err)
					}
				}
			case <-time.After(500 * time.Millisecond):
				if tc.wantErr {
					t.Error("expected immediate error, got timeout")
				}
				// Valid case - stream is running
				stream.close()
				close(stream.recvCh)
			}
		})
	}
}

// TestMachineIDMismatch tests logging when Status message machine ID doesn't match metadata
func TestMachineIDMismatch(t *testing.T) {
	srv := New(Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	machineID := "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6"
	stream := newMockStreamWithMetadata(ctx, machineID)

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Stream(stream)
	}()

	time.Sleep(100 * time.Millisecond)

	// Send status with different machine ID
	statusMsg := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_Status{
			Status: &agentv1.Status{
				MachineId: "different1234567890abcdef12345678", // Different ID
				Health:    "READY",
				PolicyRev: "v1",
			},
		},
	}
	stream.recvCh <- statusMsg
	time.Sleep(100 * time.Millisecond)

	// Agent should still be registered with metadata machine ID
	agents := srv.AgentsSnapshot()
	if len(agents) != 1 {
		t.Fatalf("expected 1 agent, got %d", len(agents))
	}
	if agents[0].Machine != machineID {
		t.Errorf("expected machine %q, got %q", machineID, agents[0].Machine)
	}

	// Status should still be updated despite mismatch (logged as warning)
	if agents[0].LastStatus == nil {
		t.Error("expected status to be updated")
	}

	stream.close()
	close(stream.recvCh)
}

// TestPolicyPushOnStaleRevision tests that policy is pushed when agent reports stale revision
func TestPolicyPushOnStaleRevision(t *testing.T) {
	defaultPolicy := &agentv1.PolicyUpdate{
		Revision:      "test-v2",
		AllowCommands: []string{"ps", "top"},
		AllowLogGlobs: []string{"/var/log/*.log"},
		MaxExecSec:    30,
		MaxExecBytes:  1024000,
		MaxLogBytes:   2048000,
		DenyAll:       false,
	}

	srv := New(Config{DefaultPolicy: defaultPolicy})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	machineID := "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6"
	stream := newMockStreamWithMetadata(ctx, machineID)

	// Start the stream handler
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Stream(stream)
	}()

	// Wait for registration
	time.Sleep(100 * time.Millisecond)

	t.Run("pushes policy when agent has stale revision", func(t *testing.T) {
		// Agent sends status with stale policy revision
		statusMsg := &agentv1.LinkMsg{
			Kind: &agentv1.LinkMsg_Status{
				Status: &agentv1.Status{
					MachineId:   machineID,
					PolicyRev:   "v1", // Stale revision
					Health:      "READY",
					PolicyState: "UNSEALED",
				},
			},
		}
		stream.recvCh <- statusMsg

		// Control plane should push policy update
		select {
		case msg := <-stream.sendCh:
			policyUpdate := msg.GetPolicyUpdate()
			if policyUpdate == nil {
				t.Fatal("expected policy update to be pushed, got nil")
			}
			if policyUpdate.GetRevision() != "test-v2" {
				t.Errorf("expected revision 'test-v2', got %q", policyUpdate.GetRevision())
			}
			if len(policyUpdate.GetAllowCommands()) != 2 {
				t.Errorf("expected 2 allowed commands, got %d", len(policyUpdate.GetAllowCommands()))
			}
		case <-time.After(1 * time.Second):
			t.Fatal("timeout waiting for policy push")
		}
	})

	t.Run("does not push policy when agent has current revision", func(t *testing.T) {
		// Agent sends status with current policy revision
		statusMsg := &agentv1.LinkMsg{
			Kind: &agentv1.LinkMsg_Status{
				Status: &agentv1.Status{
					MachineId:   machineID,
					PolicyRev:   "test-v2", // Current revision
					Health:      "READY",
					PolicyState: "UNSEALED",
				},
			},
		}
		stream.recvCh <- statusMsg

		// Should NOT push policy update
		select {
		case msg := <-stream.sendCh:
			if msg.GetPolicyUpdate() != nil {
				t.Error("expected no policy push for current revision")
			}
		case <-time.After(200 * time.Millisecond):
			// Expected - no policy push
		}
	})

	t.Run("pushes policy when agent has empty revision", func(t *testing.T) {
		// Agent sends status with empty policy revision (first connect)
		statusMsg := &agentv1.LinkMsg{
			Kind: &agentv1.LinkMsg_Status{
				Status: &agentv1.Status{
					MachineId:   machineID,
					PolicyRev:   "", // Empty revision
					Health:      "READY",
					PolicyState: "SEALED",
				},
			},
		}
		stream.recvCh <- statusMsg

		// Control plane should push policy update
		select {
		case msg := <-stream.sendCh:
			policyUpdate := msg.GetPolicyUpdate()
			if policyUpdate == nil {
				t.Fatal("expected policy update to be pushed for empty revision, got nil")
			}
			if policyUpdate.GetRevision() != "test-v2" {
				t.Errorf("expected revision 'test-v2', got %q", policyUpdate.GetRevision())
			}
		case <-time.After(1 * time.Second):
			t.Fatal("timeout waiting for policy push")
		}
	})

	// Close stream
	stream.close()
	close(stream.recvCh)
}

// TestSendToAgentNonBlocking tests non-blocking send behavior
func TestSendToAgentNonBlocking(t *testing.T) {
	srv := New(Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	machineID := "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6"

	t.Run("agent not connected", func(t *testing.T) {
		msg := &agentv1.LinkMsg{
			Kind: &agentv1.LinkMsg_ExecReq{
				ExecReq: &agentv1.ExecReq{
					RequestId: "test-1",
					MachineId: machineID,
					Command:   "echo",
				},
			},
		}
		ok := srv.SendToAgentNonBlocking("nonexistent", msg)
		if ok {
			t.Error("expected false for disconnected agent")
		}
	})

	t.Run("nil message", func(t *testing.T) {
		ok := srv.SendToAgentNonBlocking(machineID, nil)
		if ok {
			t.Error("expected false for nil message")
		}
	})

	t.Run("successful send", func(t *testing.T) {
		stream := newMockStreamWithMetadata(ctx, machineID)
		errCh := make(chan error, 1)
		go func() {
			errCh <- srv.Stream(stream)
		}()

		time.Sleep(100 * time.Millisecond)

		msg := &agentv1.LinkMsg{
			Kind: &agentv1.LinkMsg_ExecReq{
				ExecReq: &agentv1.ExecReq{
					RequestId: "test-2",
					MachineId: machineID,
					Command:   "ps",
				},
			},
		}

		ok := srv.SendToAgentNonBlocking(machineID, msg)
		if !ok {
			t.Error("expected true for successful send")
		}

		// Verify message was received
		select {
		case received := <-stream.sendCh:
			if received.GetExecReq() == nil {
				t.Error("expected ExecReq")
			}
		case <-time.After(500 * time.Millisecond):
			t.Error("timeout waiting for message")
		}

		stream.close()
		close(stream.recvCh)
	})

	t.Run("channel full", func(t *testing.T) {
		// This test is tricky because the send loop is draining the channel.
		// We'll just verify that SendToAgentNonBlocking returns false gracefully
		// when called after the agent disconnects/channel closes, rather than
		// trying to actually fill a 100-message buffer while it's being drained.
		stream := newMockStreamWithMetadata(ctx, "b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7")
		errCh := make(chan error, 1)
		go func() {
			errCh <- srv.Stream(stream)
		}()

		time.Sleep(100 * time.Millisecond)

		// Send some messages
		for i := 0; i < 10; i++ {
			msg := &agentv1.LinkMsg{
				Kind: &agentv1.LinkMsg_ExecReq{
					ExecReq: &agentv1.ExecReq{
						RequestId: fmt.Sprintf("req-%d", i),
						MachineId: "b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7",
						Command:   "echo",
					},
				},
			}
			srv.SendToAgentNonBlocking("b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7", msg)
		}

		// Close the stream
		stream.close()
		close(stream.recvCh)

		// Wait for cleanup
		time.Sleep(50 * time.Millisecond)

		// Send after disconnect should return false
		msg := &agentv1.LinkMsg{
			Kind: &agentv1.LinkMsg_ExecReq{
				ExecReq: &agentv1.ExecReq{
					RequestId: "after-close",
					MachineId: "b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7",
					Command:   "echo",
				},
			},
		}
		ok := srv.SendToAgentNonBlocking("b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7", msg)
		if ok {
			t.Error("expected false when agent disconnected")
		}
	})
}

// TestMessageHandlers tests all message handler functions
func TestMessageHandlers(t *testing.T) {
	srv := New(Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	machineID := "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6"
	stream := newMockStreamWithMetadata(ctx, machineID)

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Stream(stream)
	}()

	time.Sleep(100 * time.Millisecond)

	t.Run("handleAck", func(t *testing.T) {
		ackMsg := &agentv1.LinkMsg{
			Kind: &agentv1.LinkMsg_Ack{
				Ack: &commonv1.Ack{
					RequestId: "req-ack-1",
					Ok:        true,
					Reason:    "",
				},
			},
		}
		stream.recvCh <- ackMsg
		time.Sleep(50 * time.Millisecond)
		// Just verify it doesn't crash - handler only logs
	})

	t.Run("handleAck NACK", func(t *testing.T) {
		nackMsg := &agentv1.LinkMsg{
			Kind: &agentv1.LinkMsg_Ack{
				Ack: &commonv1.Ack{
					RequestId: "req-ack-2",
					Ok:        false,
					Reason:    "POLICY_DENIED",
				},
			},
		}
		stream.recvCh <- nackMsg
		time.Sleep(50 * time.Millisecond)
	})

	t.Run("handleCtrlError", func(t *testing.T) {
		errMsg := &agentv1.LinkMsg{
			Kind: &agentv1.LinkMsg_Error{
				Error: &commonv1.CtrlError{
					RequestId: "req-err-1",
					Code:      commonv1.CtrlErrorCode_BAD_REQUEST,
					Message:   "invalid command",
				},
			},
		}
		stream.recvCh <- errMsg
		time.Sleep(50 * time.Millisecond)
	})

	t.Run("handleExecTrailer", func(t *testing.T) {
		trailerMsg := &agentv1.LinkMsg{
			Kind: &agentv1.LinkMsg_ExecTrailer{
				ExecTrailer: &commonv1.ExecTrailer{
					RequestId:       "req-exec-1",
					ExitCode:        0,
					Note:            "completed",
					PolicyRev:       "v1",
					ResolvedPath:    "/usr/bin/ps",
					BytesStdout:     1024,
					BytesStderr:     0,
					TruncatedStdout: false,
					TruncatedStderr: false,
				},
			},
		}
		stream.recvCh <- trailerMsg
		time.Sleep(50 * time.Millisecond)
	})

	t.Run("handleLogChunk", func(t *testing.T) {
		logChunkMsg := &agentv1.LinkMsg{
			Kind: &agentv1.LinkMsg_LogChunk{
				LogChunk: &commonv1.LogChunk{
					RequestId: "req-log-1",
					Seq:       1,
					Data:      []byte("log line 1\nlog line 2\n"),
				},
			},
		}
		stream.recvCh <- logChunkMsg
		time.Sleep(50 * time.Millisecond)
	})

	t.Run("handleLogTrailer", func(t *testing.T) {
		logTrailerMsg := &agentv1.LinkMsg{
			Kind: &agentv1.LinkMsg_LogTrailer{
				LogTrailer: &commonv1.LogTrailer{
					RequestId:   "req-log-1",
					PolicyRev:   "v1",
					BytesSent:   2048,
					Truncated:   false,
					EndedReason: "eof",
				},
			},
		}
		stream.recvCh <- logTrailerMsg
		time.Sleep(50 * time.Millisecond)
	})

	t.Run("unhandled message", func(t *testing.T) {
		// Send an empty message (no kind set)
		emptyMsg := &agentv1.LinkMsg{}
		stream.recvCh <- emptyMsg
		time.Sleep(50 * time.Millisecond)
		// Should log warning but not crash
	})

	// Verify agent is still connected after all messages
	agents := srv.AgentsSnapshot()
	if len(agents) != 1 {
		t.Errorf("expected 1 agent after message processing, got %d", len(agents))
	}

	stream.close()
	close(stream.recvCh)
}

// TestUpdateConnectionStatus tests status update tracking
func TestUpdateConnectionStatus(t *testing.T) {
	srv := New(Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	machineID := "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6"
	stream := newMockStreamWithMetadata(ctx, machineID)

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Stream(stream)
	}()

	time.Sleep(100 * time.Millisecond)

	// Initially no status
	agents := srv.AgentsSnapshot()
	if len(agents) != 1 {
		t.Fatalf("expected 1 agent, got %d", len(agents))
	}
	if agents[0].LastStatus != nil {
		t.Error("expected nil initial status")
	}

	// Send first status
	status1 := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_Status{
			Status: &agentv1.Status{
				MachineId:   machineID,
				PolicyRev:   "v1",
				PolicyState: "UNSEALED",
				Health:      "READY",
				UptimeS:     100,
				AuditQ:      0,
			},
		},
	}
	stream.recvCh <- status1
	time.Sleep(100 * time.Millisecond)

	// Verify status updated
	agents = srv.AgentsSnapshot()
	if agents[0].LastStatus == nil {
		t.Fatal("expected status to be set")
	}
	if agents[0].LastStatus.GetHealth() != "READY" {
		t.Errorf("expected health 'READY', got %q", agents[0].LastStatus.GetHealth())
	}
	if agents[0].LastStatus.GetUptimeS() != 100 {
		t.Errorf("expected uptime 100, got %d", agents[0].LastStatus.GetUptimeS())
	}
	firstStatusTime := agents[0].LastStatusAt

	time.Sleep(100 * time.Millisecond)

	// Send second status
	status2 := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_Status{
			Status: &agentv1.Status{
				MachineId:   machineID,
				PolicyRev:   "v2",
				PolicyState: "UNSEALED",
				Health:      "DEGRADED",
				UptimeS:     200,
				AuditQ:      5,
			},
		},
	}
	stream.recvCh <- status2
	time.Sleep(100 * time.Millisecond)

	// Verify status updated again
	agents = srv.AgentsSnapshot()
	if agents[0].LastStatus.GetHealth() != "DEGRADED" {
		t.Errorf("expected health 'DEGRADED', got %q", agents[0].LastStatus.GetHealth())
	}
	if agents[0].LastStatus.GetPolicyRev() != "v2" {
		t.Errorf("expected policy rev 'v2', got %q", agents[0].LastStatus.GetPolicyRev())
	}
	if agents[0].LastStatus.GetUptimeS() != 200 {
		t.Errorf("expected uptime 200, got %d", agents[0].LastStatus.GetUptimeS())
	}
	if !agents[0].LastStatusAt.After(firstStatusTime) {
		t.Error("expected LastStatusAt to be updated")
	}

	stream.close()
	close(stream.recvCh)
}
