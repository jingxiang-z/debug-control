package machine

import (
	"os"
	"path/filepath"
	"testing"
)

func TestValidateMachineID(t *testing.T) {
	tests := []struct {
		name      string
		machineID string
		wantErr   bool
	}{
		{
			name:      "valid machine ID",
			machineID: "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6",
			wantErr:   false,
		},
		{
			name:      "all zeros",
			machineID: "00000000000000000000000000000000",
			wantErr:   false,
		},
		{
			name:      "all f's",
			machineID: "ffffffffffffffffffffffffffffffff",
			wantErr:   false,
		},
		{
			name:      "empty string",
			machineID: "",
			wantErr:   true,
		},
		{
			name:      "too short",
			machineID: "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5",
			wantErr:   true,
		},
		{
			name:      "too long",
			machineID: "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6ff",
			wantErr:   true,
		},
		{
			name:      "uppercase letters",
			machineID: "A1B2C3D4E5F6A7B8C9D0E1F2A3B4C5D6",
			wantErr:   true,
		},
		{
			name:      "contains dashes",
			machineID: "a1b2c3d4-e5f6-a7b8-c9d0-e1f2a3b4c5d6",
			wantErr:   true,
		},
		{
			name:      "contains invalid characters",
			machineID: "g1h2i3j4k5l6m7n8o9p0q1r2s3t4u5v6",
			wantErr:   true,
		},
		{
			name:      "contains spaces",
			machineID: "a1b2c3d4 e5f6a7b8c9d0e1f2a3b4c5d6",
			wantErr:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateMachineID(tt.machineID)
			if (err != nil) != tt.wantErr {
				t.Errorf("ValidateMachineID() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestGetMachineIDFromPath(t *testing.T) {
	tests := []struct {
		name        string
		fileContent string
		wantErr     bool
		want        string
	}{
		{
			name:        "valid machine ID",
			fileContent: "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6\n",
			wantErr:     false,
			want:        "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6",
		},
		{
			name:        "valid with trailing whitespace",
			fileContent: "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6  \n\n",
			wantErr:     false,
			want:        "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6",
		},
		{
			name:        "valid with leading whitespace",
			fileContent: "  \na1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6\n",
			wantErr:     false,
			want:        "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6",
		},
		{
			name:        "invalid format",
			fileContent: "invalid-machine-id\n",
			wantErr:     true,
		},
		{
			name:        "empty file",
			fileContent: "",
			wantErr:     true,
		},
		{
			name:        "only whitespace",
			fileContent: "   \n\n  ",
			wantErr:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create a temporary file
			tmpDir := t.TempDir()
			tmpFile := filepath.Join(tmpDir, "machine-id")

			if err := os.WriteFile(tmpFile, []byte(tt.fileContent), 0644); err != nil {
				t.Fatalf("failed to create temp file: %v", err)
			}

			// Test the actual function with temp file path
			machineID, err := GetMachineIDFromPath(tmpFile)
			if (err != nil) != tt.wantErr {
				t.Errorf("GetMachineIDFromPath() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			if !tt.wantErr && machineID != tt.want {
				t.Errorf("GetMachineIDFromPath() = %q, want %q", machineID, tt.want)
			}
		})
	}
}

func TestGetMachineIDFromPath_FileNotFound(t *testing.T) {
	_, err := GetMachineIDFromPath("/nonexistent/path/machine-id")
	if err == nil {
		t.Error("GetMachineIDFromPath() expected error for nonexistent file, got nil")
	}
}
