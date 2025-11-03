package client

import (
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
