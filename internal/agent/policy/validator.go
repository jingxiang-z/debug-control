package policy

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
)

// Validate checks that a policy update is well-formed.
func Validate(policy *agentv1.PolicyUpdate) error {
	if policy == nil {
		return fmt.Errorf("policy cannot be nil")
	}

	if policy.GetRevision() == "" {
		return fmt.Errorf("policy revision cannot be empty")
	}

	// If denyAll is set, no other validation needed
	if policy.GetDenyAll() {
		return nil
	}

	// Validate that limits are reasonable
	if policy.GetMaxExecSec() == 0 && len(policy.GetAllowCommands()) > 0 {
		return fmt.Errorf("max_exec_sec must be > 0 when commands are allowed")
	}

	return nil
}

// ValidateCommand checks if a command is allowed by the policy and returns the resolved path.
func ValidateCommand(policy *agentv1.PolicyUpdate, command string) (resolvedPath string, err error) {
	if policy == nil {
		return "", fmt.Errorf("no policy available")
	}

	if policy.GetDenyAll() {
		return "", fmt.Errorf("policy sealed (deny_all=true)")
	}

	// Check if command is in allow list
	allowed := false
	for _, allowCmd := range policy.GetAllowCommands() {
		if allowCmd == command {
			allowed = true
			break
		}
	}

	if !allowed {
		return "", fmt.Errorf("command %q not in policy allow-list", command)
	}

	// Resolve command path using PATH lookup
	resolvedPath, err = exec.LookPath(command)
	if err != nil {
		return "", fmt.Errorf("command %q not found in PATH: %w", command, err)
	}

	// Resolve symlinks to get canonical path
	canonicalPath, err := filepath.EvalSymlinks(resolvedPath)
	if err != nil {
		return "", fmt.Errorf("failed to resolve symlinks for %q: %w", resolvedPath, err)
	}

	// Verify the resolved path is executable
	info, err := os.Stat(canonicalPath)
	if err != nil {
		return "", fmt.Errorf("cannot stat resolved path %q: %w", canonicalPath, err)
	}

	if info.IsDir() {
		return "", fmt.Errorf("resolved path %q is a directory, not executable", canonicalPath)
	}

	// Check executable bit (Unix-specific, but okay for this project)
	if info.Mode().Perm()&0111 == 0 {
		return "", fmt.Errorf("resolved path %q is not executable", canonicalPath)
	}

	return canonicalPath, nil
}

// ValidateLogPath checks if a log file path is allowed by the policy.
func ValidateLogPath(policy *agentv1.PolicyUpdate, filePath string) (resolvedPath string, err error) {
	if policy == nil {
		return "", fmt.Errorf("no policy available")
	}

	if policy.GetDenyAll() {
		return "", fmt.Errorf("policy sealed (deny_all=true)")
	}

	// Ensure path is absolute
	if !filepath.IsAbs(filePath) {
		return "", fmt.Errorf("log path must be absolute: %q", filePath)
	}

	// Resolve symlinks to canonical path
	canonicalPath, err := filepath.EvalSymlinks(filePath)
	if err != nil {
		// File might not exist yet for follow mode, so try the directory
		dir := filepath.Dir(filePath)
		if _, statErr := os.Stat(dir); statErr != nil {
			return "", fmt.Errorf("log path or parent directory not found: %q", filePath)
		}
		// Use the original path if symlink resolution fails
		canonicalPath = filePath
	}

	// Check against allow_log_globs patterns
	matched := false
	for _, glob := range policy.GetAllowLogGlobs() {
		match, err := filepath.Match(glob, canonicalPath)
		if err != nil {
			// Invalid glob pattern - skip it
			continue
		}
		if match {
			matched = true
			break
		}
		// Also try matching against the original path (before symlink resolution)
		if canonicalPath != filePath {
			match, err = filepath.Match(glob, filePath)
			if err == nil && match {
				matched = true
				break
			}
		}
	}

	if !matched {
		return "", fmt.Errorf("log path %q does not match any allow_log_globs", filePath)
	}

	return canonicalPath, nil
}

// ValidateJournalUnit checks if a journald unit is allowed by the policy.
func ValidateJournalUnit(policy *agentv1.PolicyUpdate, unit string) error {
	if policy == nil {
		return fmt.Errorf("no policy available")
	}

	if policy.GetDenyAll() {
		return fmt.Errorf("policy sealed (deny_all=true)")
	}

	// Sanitize unit name (prevent injection)
	if strings.ContainsAny(unit, "\n\r\t\x00") {
		return fmt.Errorf("invalid journal unit name: contains control characters")
	}

	// Check against allow list
	allowed := false
	for _, allowUnit := range policy.GetAllowJournalUnits() {
		if allowUnit == unit {
			allowed = true
			break
		}
	}

	if !allowed {
		return fmt.Errorf("journal unit %q not in policy allow-list", unit)
	}

	return nil
}
