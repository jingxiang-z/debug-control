package machine

import (
	"fmt"
	"os"
	"regexp"
	"strings"
)

const (
	// machineIDPath is the standard systemd machine-id location
	machineIDPath = "/etc/machine-id"

	// machineIDPattern matches valid systemd machine-id format (32 hex chars)
	machineIDPattern = "^[a-f0-9]{32}$"
)

// GetMachineID reads and returns the systemd machine-id from /etc/machine-id.
// Returns an error if the file cannot be read or the ID is invalid.
func GetMachineID() (string, error) {
	return GetMachineIDFromPath(machineIDPath)
}

// GetMachineIDFromPath reads and validates a machine-id from the specified path.
// This is useful for testing and non-standard installations.
func GetMachineIDFromPath(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("failed to read machine-id from %s: %w", path, err)
	}

	// Trim whitespace and newlines
	machineID := strings.TrimSpace(string(data))

	// Validate format
	if err := ValidateMachineID(machineID); err != nil {
		return "", fmt.Errorf("invalid machine-id in %s: %w", path, err)
	}

	return machineID, nil
}

// ValidateMachineID checks if a machine ID conforms to systemd format.
// Format: 32 lowercase hexadecimal characters (no dashes or other separators).
func ValidateMachineID(machineID string) error {
	if machineID == "" {
		return fmt.Errorf("machine-id cannot be empty")
	}

	matched, err := regexp.MatchString(machineIDPattern, machineID)
	if err != nil {
		return fmt.Errorf("failed to validate machine-id pattern: %w", err)
	}

	if !matched {
		return fmt.Errorf("machine-id must be 32 lowercase hexadecimal characters, got: %q", machineID)
	}

	return nil
}
