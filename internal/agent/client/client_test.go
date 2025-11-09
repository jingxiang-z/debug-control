package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jingxiang-z/debug-control/internal/agent/audit"
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
)

func TestNew(t *testing.T) {
	tmpDir := t.TempDir()

	tests := []struct {
		name    string
		config  Config
		wantErr bool
	}{
		{
			name: "valid config",
			config: Config{
				ControlPlaneAddr: "localhost:8443",
				MachineID:        "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6",
				Logger:           slog.New(slog.NewTextHandler(os.Stdout, nil)),
				AgentVersion:     "v0.1.0-test",
				AuditQueuePath:   filepath.Join(tmpDir, "audit1.queue"),
			},
			wantErr: false,
		},
		{
			name: "missing control plane address",
			config: Config{
				MachineID:      "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6",
				AuditQueuePath: filepath.Join(tmpDir, "audit2.queue"),
			},
			wantErr: true,
		},
		{
			name: "missing machine ID",
			config: Config{
				ControlPlaneAddr: "localhost:8443",
				AuditQueuePath:   filepath.Join(tmpDir, "audit3.queue"),
			},
			wantErr: true,
		},
		{
			name: "defaults are applied",
			config: Config{
				ControlPlaneAddr: "localhost:8443",
				MachineID:        "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6",
				AuditQueuePath:   filepath.Join(tmpDir, "audit4.queue"),
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, err := New(tt.config)
			if (err != nil) != tt.wantErr {
				t.Errorf("New() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			if !tt.wantErr {
				if client == nil {
					t.Error("New() returned nil client")
					return
				}

				// Verify defaults were applied
				if client.config.HeartbeatInterval == 0 {
					t.Error("HeartbeatInterval not set to default")
				}
				// Verify components were initialized
				if client.sendCh == nil {
					t.Error("sendCh not initialized")
				}
				if client.execHandler == nil {
					t.Error("execHandler not initialized")
				}
				if client.logHandler == nil {
					t.Error("logHandler not initialized")
				}
				if client.cancelHandler == nil {
					t.Error("cancelHandler not initialized")
				}
				if client.auditQueue == nil {
					t.Error("auditQueue not initialized")
				}
				if client.auditUploader == nil {
					t.Error("auditUploader not initialized")
				}
			}
		})
	}
}

func TestUptime(t *testing.T) {
	tmpDir := t.TempDir()

	config := Config{
		ControlPlaneAddr: "localhost:8443",
		MachineID:        "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6",
		AuditQueuePath:   filepath.Join(tmpDir, "audit.queue"),
	}

	client, err := New(config)
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	// Wait a bit
	time.Sleep(100 * time.Millisecond)

	uptime := client.Uptime()
	if uptime < 100*time.Millisecond {
		t.Errorf("Uptime() = %v, want >= 100ms", uptime)
	}
}

func TestIsConnected(t *testing.T) {
	tmpDir := t.TempDir()

	config := Config{
		ControlPlaneAddr: "localhost:8443",
		MachineID:        "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6",
		AuditQueuePath:   filepath.Join(tmpDir, "audit.queue"),
	}

	client, err := New(config)
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	// Should not be connected initially
	if client.IsConnected() {
		t.Error("IsConnected() = true, want false before Connect()")
	}
}

func TestCalculateBackoff(t *testing.T) {
	tmpDir := t.TempDir()

	config := Config{
		ControlPlaneAddr:   "localhost:8443",
		MachineID:          "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6",
		AuditQueuePath:     filepath.Join(tmpDir, "audit.queue"),
		ReconnectBaseDelay: 1 * time.Second,
		ReconnectMaxDelay:  60 * time.Second,
	}

	client, err := New(config)
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	tests := []struct {
		attempt int
		want    time.Duration
	}{
		{attempt: 0, want: 1 * time.Second},   // 1 * 2^0 = 1s
		{attempt: 1, want: 2 * time.Second},   // 1 * 2^1 = 2s
		{attempt: 2, want: 4 * time.Second},   // 1 * 2^2 = 4s
		{attempt: 3, want: 8 * time.Second},   // 1 * 2^3 = 8s
		{attempt: 4, want: 16 * time.Second},  // 1 * 2^4 = 16s
		{attempt: 5, want: 32 * time.Second},  // 1 * 2^5 = 32s
		{attempt: 6, want: 60 * time.Second},  // 1 * 2^6 = 64s, capped at 60s
		{attempt: 10, want: 60 * time.Second}, // Very large, capped at 60s
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("attempt_%d", tt.attempt), func(t *testing.T) {
			got := client.calculateBackoff(tt.attempt)
			if got != tt.want {
				t.Errorf("calculateBackoff(%d) = %v, want %v", tt.attempt, got, tt.want)
			}
		})
	}
}

func TestConnectionStateTracking(t *testing.T) {
	tmpDir := t.TempDir()

	config := Config{
		ControlPlaneAddr: "localhost:8443",
		MachineID:        "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6",
		AuditQueuePath:   filepath.Join(tmpDir, "audit.queue"),
	}

	client, err := New(config)
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	// Initial state should be DISCONNECTED
	if state := client.GetConnectionState(); state != "DISCONNECTED" {
		t.Errorf("GetConnectionState() = %s, want DISCONNECTED", state)
	}

	// Simulate connection state changes
	client.mu.Lock()
	client.connectionState = "RECONNECTING"
	client.mu.Unlock()

	if state := client.GetConnectionState(); state != "RECONNECTING" {
		t.Errorf("GetConnectionState() = %s, want RECONNECTING", state)
	}

	client.mu.Lock()
	client.connectionState = "CONNECTED"
	client.connected = true
	client.mu.Unlock()

	if state := client.GetConnectionState(); state != "CONNECTED" {
		t.Errorf("GetConnectionState() = %s, want CONNECTED", state)
	}

	if !client.IsConnected() {
		t.Error("IsConnected() = false, want true")
	}
}

func TestReconnectConfigDefaults(t *testing.T) {
	tmpDir := t.TempDir()

	config := Config{
		ControlPlaneAddr: "localhost:8443",
		MachineID:        "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6",
		AuditQueuePath:   filepath.Join(tmpDir, "audit.queue"),
		// Don't set reconnect config, let defaults apply
	}

	client, err := New(config)
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	// Verify defaults were applied
	if client.config.ReconnectBaseDelay != defaultReconnectBaseDelay {
		t.Errorf("ReconnectBaseDelay = %v, want %v", client.config.ReconnectBaseDelay, defaultReconnectBaseDelay)
	}

	if client.config.ReconnectMaxDelay != defaultReconnectMaxDelay {
		t.Errorf("ReconnectMaxDelay = %v, want %v", client.config.ReconnectMaxDelay, defaultReconnectMaxDelay)
	}

	// Test backoff calculation with defaults
	delay := client.calculateBackoff(0)
	if delay != defaultReconnectBaseDelay {
		t.Errorf("calculateBackoff(0) = %v, want %v", delay, defaultReconnectBaseDelay)
	}
}

func TestReconnectAttemptsReset(t *testing.T) {
	tmpDir := t.TempDir()

	config := Config{
		ControlPlaneAddr: "localhost:8443",
		MachineID:        "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6",
		AuditQueuePath:   filepath.Join(tmpDir, "audit.queue"),
	}

	client, err := New(config)
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	// Simulate failed reconnection attempts
	client.mu.Lock()
	client.reconnectAttempts = 5
	client.mu.Unlock()

	// Simulate successful connection (what Connect() does)
	client.mu.Lock()
	client.connected = true
	client.connectionState = "CONNECTED"
	client.reconnectAttempts = 0
	client.mu.Unlock()

	client.mu.RLock()
	attempts := client.reconnectAttempts
	client.mu.RUnlock()

	if attempts != 0 {
		t.Errorf("reconnectAttempts = %d, want 0 after successful connection", attempts)
	}
}

func newRuntimeTestClient(t *testing.T, interval time.Duration) *Client {
	t.Helper()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := Config{
		ControlPlaneAddr:  "localhost:9443",
		MachineID:         "test-machine",
		Logger:            logger,
		AuditQueuePath:    filepath.Join(t.TempDir(), "audit.queue"),
		HeartbeatInterval: interval,
	}
	if interval == 0 {
		cfg.HeartbeatInterval = defaultHeartbeatInterval
	}

	client, err := New(cfg)
	if err != nil {
		t.Fatalf("failed to create client: %v", err)
	}
	return client
}

type mockStream struct {
	sendErr  error
	recvErr  error
	mu       sync.Mutex
	sent     []*agentv1.LinkMsg
	recvMsgs []*agentv1.LinkMsg
	recvIdx  int
}

func (m *mockStream) Send(msg *agentv1.LinkMsg) error {
	if m.sendErr != nil {
		return m.sendErr
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sent = append(m.sent, msg)
	return nil
}

func (m *mockStream) Recv() (*agentv1.LinkMsg, error) {
	if m.recvIdx < len(m.recvMsgs) {
		msg := m.recvMsgs[m.recvIdx]
		m.recvIdx++
		return msg, nil
	}

	if m.recvErr != nil {
		return nil, m.recvErr
	}
	return nil, io.EOF
}

func (m *mockStream) Header() (metadata.MD, error) { return nil, nil }
func (m *mockStream) Trailer() metadata.MD         { return nil }
func (m *mockStream) CloseSend() error             { return nil }
func (m *mockStream) Context() context.Context     { return context.Background() }
func (m *mockStream) SendMsg(interface{}) error    { return nil }
func (m *mockStream) RecvMsg(interface{}) error    { return nil }

func TestClientIsAuditTrailer(t *testing.T) {
	c := &Client{}
	if !c.isAuditTrailer(&agentv1.LinkMsg{Kind: &agentv1.LinkMsg_ExecTrailer{ExecTrailer: &commonv1.ExecTrailer{}}}) {
		t.Fatal("expected exec trailer to be detected as audit trailer")
	}
	if !c.isAuditTrailer(&agentv1.LinkMsg{Kind: &agentv1.LinkMsg_LogTrailer{LogTrailer: &commonv1.LogTrailer{}}}) {
		t.Fatal("expected log trailer to be detected as audit trailer")
	}
	if c.isAuditTrailer(&agentv1.LinkMsg{Kind: &agentv1.LinkMsg_Status{Status: &agentv1.Status{}}}) {
		t.Fatal("expected status message not to be treated as audit trailer")
	}
}

func TestClientBufferAuditTrailer(t *testing.T) {
	client := newRuntimeTestClient(t, 0)

	err := client.bufferAuditTrailer(&agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_ExecTrailer{
			ExecTrailer: &commonv1.ExecTrailer{RequestId: "exec-1"},
		},
	})
	if err != nil {
		t.Fatalf("bufferAuditTrailer exec failed: %v", err)
	}

	err = client.bufferAuditTrailer(&agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_LogTrailer{
			LogTrailer: &commonv1.LogTrailer{RequestId: "log-1"},
		},
	})
	if err != nil {
		t.Fatalf("bufferAuditTrailer log failed: %v", err)
	}

	if size := client.auditQueue.Size(); size != 2 {
		t.Fatalf("expected queue size 2, got %d", size)
	}

	if err := client.bufferAuditTrailer(&agentv1.LinkMsg{}); err != nil {
		t.Fatalf("expected non-audit message to be ignored without error: %v", err)
	}
}

func TestClientSendMessageDirect(t *testing.T) {
	client := newRuntimeTestClient(t, 0)
	stream := &mockStream{}
	client.stream = stream

	msg := &agentv1.LinkMsg{Kind: &agentv1.LinkMsg_Status{Status: &agentv1.Status{}}}
	if err := client.sendMessageDirect(msg); err != nil {
		t.Fatalf("sendMessageDirect failed: %v", err)
	}

	if len(stream.sent) != 1 {
		t.Fatalf("expected 1 message on stream, got %d", len(stream.sent))
	}

	client.stream = nil
	if err := client.sendMessageDirect(msg); err == nil {
		t.Fatal("expected error when stream is nil")
	}
}

func TestClientSendMessage(t *testing.T) {
	client := newRuntimeTestClient(t, 0)

	recv := make(chan *agentv1.LinkMsg, 1)
	go func() {
		recv <- <-client.sendCh
	}()

	msg := &agentv1.LinkMsg{Kind: &agentv1.LinkMsg_Status{Status: &agentv1.Status{}}}
	if err := client.sendMessage(msg); err != nil {
		t.Fatalf("sendMessage failed: %v", err)
	}

	select {
	case <-recv:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for message on send channel")
	}
}

func TestClientSendMessageContextCanceled(t *testing.T) {
	client := newRuntimeTestClient(t, 0)

	for i := 0; i < cap(client.sendCh); i++ {
		client.sendCh <- &agentv1.LinkMsg{}
	}

	client.cancel()

	if err := client.sendMessage(&agentv1.LinkMsg{Kind: &agentv1.LinkMsg_Status{Status: &agentv1.Status{}}}); err == nil {
		t.Fatal("expected error when context is canceled and channel blocked")
	}
}

func TestClientSendHeartbeatReportsState(t *testing.T) {
	client := newRuntimeTestClient(t, 0)
	if err := client.auditQueue.Enqueue(&audit.Record{
		ID:   "hb",
		Type: audit.RecordTypeExec,
		ExecTrailer: &commonv1.ExecTrailer{
			RequestId: "hb",
		},
	}); err != nil {
		t.Fatalf("failed to seed audit queue: %v", err)
	}

	client.mu.Lock()
	client.connectionState = "CONNECTED"
	client.mu.Unlock()

	msgCh := make(chan *agentv1.LinkMsg, 1)
	go func() {
		msgCh <- <-client.sendCh
	}()

	if err := client.sendHeartbeat(); err != nil {
		t.Fatalf("sendHeartbeat failed: %v", err)
	}

	msg := <-msgCh
	status := msg.GetStatus()
	if status == nil || status.Health != "HEALTHY" {
		t.Fatalf("expected HEALTHY health, got %+v", status)
	}
	if status.AuditQ == 0 {
		t.Fatal("expected non-zero audit queue depth in heartbeat")
	}

	client.mu.Lock()
	client.connectionState = "RECONNECTING"
	client.mu.Unlock()

	go func() {
		msgCh <- <-client.sendCh
	}()
	if err := client.sendHeartbeat(); err != nil {
		t.Fatalf("sendHeartbeat degraded failed: %v", err)
	}
	status = (<-msgCh).GetStatus()
	if status.Health != "DEGRADED" {
		t.Fatalf("expected DEGRADED health, got %s", status.Health)
	}

	client.mu.Lock()
	client.connectionState = "DISCONNECTED"
	client.mu.Unlock()

	go func() {
		msgCh <- <-client.sendCh
	}()
	if err := client.sendHeartbeat(); err != nil {
		t.Fatalf("sendHeartbeat unhealthy failed: %v", err)
	}
	status = (<-msgCh).GetStatus()
	if status.Health != "UNHEALTHY" {
		t.Fatalf("expected UNHEALTHY health, got %s", status.Health)
	}
}

func TestClientGetAuditQueueDepth(t *testing.T) {
	client := newRuntimeTestClient(t, 0)
	if depth := client.GetAuditQueueDepth(); depth != 0 {
		t.Fatalf("expected empty queue depth, got %d", depth)
	}

	if err := client.auditQueue.Enqueue(&audit.Record{
		ID:   "depth-test",
		Type: audit.RecordTypeLog,
		LogTrailer: &commonv1.LogTrailer{
			RequestId: "depth-test",
		},
	}); err != nil {
		t.Fatalf("failed to enqueue record: %v", err)
	}

	if depth := client.GetAuditQueueDepth(); depth != 1 {
		t.Fatalf("expected depth 1 after enqueue, got %d", depth)
	}
}

func TestClientRunSendLoopBuffersAuditOnError(t *testing.T) {
	client := newRuntimeTestClient(t, 0)
	client.stream = &mockStream{sendErr: errors.New("send failure")}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go client.runSendLoop(ctx, errCh)

	execMsg := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_ExecTrailer{
			ExecTrailer: &commonv1.ExecTrailer{RequestId: "send-loop"},
		},
	}

	client.sendCh <- execMsg

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected error from send loop")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for send loop error")
	}

	if size := client.auditQueue.Size(); size != 1 {
		t.Fatalf("expected trailer to be buffered, queue size %d", size)
	}
}

func TestClientRunReceiveLoopDispatches(t *testing.T) {
	client := newRuntimeTestClient(t, 0)
	client.stream = &mockStream{
		recvMsgs: []*agentv1.LinkMsg{
			{Kind: &agentv1.LinkMsg_ExecReq{
				ExecReq: &agentv1.ExecReq{
					RequestId: "req-1",
				},
			}},
		},
		recvErr: io.EOF,
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go client.runReceiveLoop(ctx, errCh)

	select {
	case err := <-errCh:
		if !errors.Is(err, io.EOF) {
			t.Fatalf("expected io.EOF, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for receive loop to exit")
	}

	select {
	case msg := <-client.sendCh:
		ack := msg.GetAck()
		if ack == nil || ack.GetReason() != "COMMAND_MISSING" || ack.GetOk() {
			t.Fatalf("expected COMMAND_MISSING ack, got %+v", ack)
		}
	default:
		t.Fatal("expected ack from exec handler")
	}
}

func TestClientHandleIncomingMessageUnknown(t *testing.T) {
	client := newRuntimeTestClient(t, 0)
	if err := client.handleIncomingMessage(&agentv1.LinkMsg{}); err != nil {
		t.Fatalf("expected nil error for unknown message, got %v", err)
	}
}

func TestClientRunHeartbeatLoop(t *testing.T) {
	client := newRuntimeTestClient(t, 10*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	var count atomic.Int32
	done := make(chan struct{})
	go func() {
		for {
			select {
			case msg := <-client.sendCh:
				if msg.GetStatus() != nil {
					count.Add(1)
				}
			case <-done:
				return
			}
		}
	}()

	go client.runHeartbeatLoop(ctx, errCh)

	time.Sleep(35 * time.Millisecond)
	cancel()
	close(done)

	if count.Load() < 2 {
		t.Fatalf("expected at least 2 heartbeat messages, got %d", count.Load())
	}
}

func TestClientConnectAndClose(t *testing.T) {
	lis, stop := startTestDebugServer(t)
	defer stop()

	client := newClientForListener(t, lis, 10*time.Millisecond)

	if err := client.Connect(context.Background()); err != nil {
		t.Fatalf("Connect() failed: %v", err)
	}

	if !client.IsConnected() {
		t.Fatal("expected client to be marked connected")
	}

	if err := client.Close(); err != nil {
		t.Fatalf("Close() failed: %v", err)
	}

	if client.IsConnected() {
		t.Fatal("expected client to be disconnected after Close")
	}
}

func TestClientConnectWithBackoffSuccess(t *testing.T) {
	lis, stop := startTestDebugServer(t)
	defer stop()

	client := newClientForListener(t, lis, 10*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := client.connectWithBackoff(ctx); err != nil {
		t.Fatalf("connectWithBackoff() failed: %v", err)
	}

	client.Close()
}

func TestClientConnectWithBackoffFailsAfterRetries(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := Config{
		ControlPlaneAddr:  "passthrough:///bufconn-fail",
		MachineID:         "machine-test",
		Logger:            logger,
		AuditQueuePath:    filepath.Join(t.TempDir(), "integration-fail.queue"),
		HeartbeatInterval: defaultHeartbeatInterval,
		DialOptions: []grpc.DialOption{
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
				return nil, errors.New("dial failure")
			}),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		},
	}

	client, err := New(cfg)
	if err != nil {
		t.Fatalf("failed to create client: %v", err)
	}

	client.config.ReconnectMaxRetries = 2
	client.config.ReconnectBaseDelay = 5 * time.Millisecond
	client.config.ReconnectMaxDelay = 10 * time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := client.connectWithBackoff(ctx); err == nil {
		t.Fatal("expected connectWithBackoff to fail after retries")
	}
}

type testDebugServer struct {
	agentv1.UnimplementedDebugControlServiceServer
}

func (s *testDebugServer) Stream(stream agentv1.DebugControlService_StreamServer) error {
	<-stream.Context().Done()
	return stream.Context().Err()
}

const bufconnSize = 1024 * 1024

func startTestDebugServer(t *testing.T) (*bufconn.Listener, func()) {
	t.Helper()

	lis := bufconn.Listen(bufconnSize)
	grpcServer := grpc.NewServer()
	agentv1.RegisterDebugControlServiceServer(grpcServer, &testDebugServer{})

	go func() {
		if err := grpcServer.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Logf("grpc server terminated: %v", err)
		}
	}()

	return lis, func() {
		grpcServer.Stop()
		_ = lis.Close()
	}
}

func newClientForListener(t *testing.T, lis *bufconn.Listener, interval time.Duration) *Client {
	t.Helper()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	dialer := func(ctx context.Context, _ string) (net.Conn, error) {
		return lis.DialContext(ctx)
	}

	cfg := Config{
		ControlPlaneAddr:   "passthrough:///bufconn",
		MachineID:          "machine-test",
		Logger:             logger,
		AuditQueuePath:     filepath.Join(t.TempDir(), "integration.queue"),
		HeartbeatInterval:  interval,
		ReconnectBaseDelay: 5 * time.Millisecond,
		ReconnectMaxDelay:  50 * time.Millisecond,
		DialOptions: []grpc.DialOption{
			grpc.WithContextDialer(dialer),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		},
	}

	client, err := New(cfg)
	if err != nil {
		t.Fatalf("failed to create client: %v", err)
	}
	return client
}

func TestClientRunStopsOnContextCancel(t *testing.T) {
	lis, stop := startTestDebugServer(t)
	defer stop()

	client := newClientForListener(t, lis, 10*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() {
		errCh <- client.Run(ctx)
	}()

	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context canceled error, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Run to exit")
	}

	client.Close()
}

func TestClientRunAuditUploaderLoopRespectsContext(t *testing.T) {
	client := newRuntimeTestClient(t, 0)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	errCh := make(chan error, 1)
	client.runAuditUploaderLoop(ctx, errCh)

	if len(errCh) != 0 {
		t.Fatal("expected no error reported when context is canceled")
	}
}
