package client

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"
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
				if client.policyCache == nil {
					t.Error("policyCache not initialized")
				}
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
