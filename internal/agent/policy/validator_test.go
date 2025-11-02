package policy

import (
	"strings"
	"testing"

	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
)

// TestValidateCommand_Success tests successful command validation
func TestValidateCommand_Success(t *testing.T) {
	policy := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowCommands: []string{"echo", "ls", "cat"},
		MaxExecSec:    30,
		MaxExecBytes:  1024 * 1024,
	}

	resolvedPath, err := ValidateCommand(policy, "echo")

	if err != nil {
		t.Fatalf("expected echo to be allowed, got error: %v", err)
	}

	if resolvedPath == "" {
		t.Errorf("expected resolved path, got empty string")
	}

	// Should resolve to absolute path
	if !strings.HasPrefix(resolvedPath, "/") {
		t.Errorf("expected absolute path, got: %s", resolvedPath)
	}
}

// TestValidateCommand_NotInAllowList tests command not in policy
func TestValidateCommand_NotInAllowList(t *testing.T) {
	policy := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowCommands: []string{"echo"},
		MaxExecSec:    30,
	}

	_, err := ValidateCommand(policy, "rm")

	if err == nil {
		t.Errorf("expected error for command not in allow-list")
	}

	if !strings.Contains(err.Error(), "not in policy allow-list") {
		t.Errorf("expected 'not in policy allow-list' error, got: %v", err)
	}
}

// TestValidateCommand_DenyAll tests sealed policy
func TestValidateCommand_DenyAll(t *testing.T) {
	policy := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowCommands: []string{"echo"},
		DenyAll:       true,
	}

	_, err := ValidateCommand(policy, "echo")

	if err == nil {
		t.Errorf("expected error for deny_all policy")
	}

	if !strings.Contains(err.Error(), "sealed") {
		t.Errorf("expected 'sealed' in error, got: %v", err)
	}
}

// TestValidateCommand_CommandNotFound tests non-existent command
func TestValidateCommand_CommandNotFound(t *testing.T) {
	policy := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowCommands: []string{"nonexistent-command-12345"},
		MaxExecSec:    30,
	}

	_, err := ValidateCommand(policy, "nonexistent-command-12345")

	if err == nil {
		t.Errorf("expected error for non-existent command")
	}

	if !strings.Contains(err.Error(), "not found in PATH") {
		t.Errorf("expected 'not found in PATH' error, got: %v", err)
	}
}

// TestValidateCommand_NilPolicy tests nil policy handling
func TestValidateCommand_NilPolicy(t *testing.T) {
	_, err := ValidateCommand(nil, "echo")

	if err == nil {
		t.Errorf("expected error for nil policy")
	}
}

// TestValidateLogPath_Success tests valid log path
func TestValidateLogPath_Success(t *testing.T) {
	policy := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowLogGlobs: []string{"/var/log/*", "/tmp/*.log"},
		MaxExecSec:    30,
	}

	// Test with /tmp/test.log
	resolvedPath, err := ValidateLogPath(policy, "/tmp/test.log")

	if err != nil {
		t.Fatalf("expected /tmp/test.log to be allowed, got error: %v", err)
	}

	if resolvedPath == "" {
		t.Errorf("expected resolved path, got empty string")
	}
}

// TestValidateLogPath_NotMatching tests path not matching globs
func TestValidateLogPath_NotMatching(t *testing.T) {
	policy := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowLogGlobs: []string{"/var/log/*"},
		MaxExecSec:    30,
	}

	_, err := ValidateLogPath(policy, "/etc/passwd")

	if err == nil {
		t.Errorf("expected error for path not matching globs")
	}

	if !strings.Contains(err.Error(), "does not match") {
		t.Errorf("expected 'does not match' error, got: %v", err)
	}
}

// TestValidateLogPath_RelativePath tests relative path rejection
func TestValidateLogPath_RelativePath(t *testing.T) {
	policy := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowLogGlobs: []string{"*"},
	}

	_, err := ValidateLogPath(policy, "relative/path.log")

	if err == nil {
		t.Errorf("expected error for relative path")
	}

	if !strings.Contains(err.Error(), "must be absolute") {
		t.Errorf("expected 'must be absolute' error, got: %v", err)
	}
}

// TestValidateLogPath_DenyAll tests sealed policy
func TestValidateLogPath_DenyAll(t *testing.T) {
	policy := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowLogGlobs: []string{"/var/log/*"},
		DenyAll:       true,
	}

	_, err := ValidateLogPath(policy, "/var/log/test.log")

	if err == nil {
		t.Errorf("expected error for deny_all policy")
	}
}

// TestValidateJournalUnit_Success tests valid journal unit
func TestValidateJournalUnit_Success(t *testing.T) {
	policy := &agentv1.PolicyUpdate{
		Revision:          "test-v1",
		AllowJournalUnits: []string{"sshd.service", "nginx.service"},
		MaxExecSec:        30,
	}

	err := ValidateJournalUnit(policy, "sshd.service")

	if err != nil {
		t.Fatalf("expected sshd.service to be allowed, got error: %v", err)
	}
}

// TestValidateJournalUnit_NotInAllowList tests unit not in policy
func TestValidateJournalUnit_NotInAllowList(t *testing.T) {
	policy := &agentv1.PolicyUpdate{
		Revision:          "test-v1",
		AllowJournalUnits: []string{"sshd.service"},
	}

	err := ValidateJournalUnit(policy, "unknown.service")

	if err == nil {
		t.Errorf("expected error for unit not in allow-list")
	}

	if !strings.Contains(err.Error(), "not in policy allow-list") {
		t.Errorf("expected 'not in policy allow-list' error, got: %v", err)
	}
}

// TestValidateJournalUnit_InvalidCharacters tests injection prevention
func TestValidateJournalUnit_InvalidCharacters(t *testing.T) {
	policy := &agentv1.PolicyUpdate{
		Revision:          "test-v1",
		AllowJournalUnits: []string{"test\ninjection.service"},
	}

	err := ValidateJournalUnit(policy, "test\ninjection.service")

	if err == nil {
		t.Errorf("expected error for unit with control characters")
	}

	if !strings.Contains(err.Error(), "control characters") {
		t.Errorf("expected 'control characters' error, got: %v", err)
	}
}

// TestValidateJournalUnit_DenyAll tests sealed policy
func TestValidateJournalUnit_DenyAll(t *testing.T) {
	policy := &agentv1.PolicyUpdate{
		Revision:          "test-v1",
		AllowJournalUnits: []string{"sshd.service"},
		DenyAll:           true,
	}

	err := ValidateJournalUnit(policy, "sshd.service")

	if err == nil {
		t.Errorf("expected error for deny_all policy")
	}
}

// TestValidate_ValidPolicy tests policy validation
func TestValidate_ValidPolicy(t *testing.T) {
	policy := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowCommands: []string{"echo"},
		MaxExecSec:    30,
		MaxExecBytes:  1024 * 1024,
	}

	err := Validate(policy)

	if err != nil {
		t.Errorf("expected valid policy, got error: %v", err)
	}
}

// TestValidate_MissingRevision tests missing revision
func TestValidate_MissingRevision(t *testing.T) {
	policy := &agentv1.PolicyUpdate{
		AllowCommands: []string{"echo"},
		MaxExecSec:    30,
	}

	err := Validate(policy)

	if err == nil {
		t.Errorf("expected error for missing revision")
	}
}

// TestValidate_DenyAllWithoutLimits tests deny_all doesn't require limits
func TestValidate_DenyAllWithoutLimits(t *testing.T) {
	policy := &agentv1.PolicyUpdate{
		Revision: "test-v1",
		DenyAll:  true,
	}

	err := Validate(policy)

	if err != nil {
		t.Errorf("expected deny_all policy to be valid without limits, got: %v", err)
	}
}

// TestValidate_MissingTimeout tests commands without timeout
func TestValidate_MissingTimeout(t *testing.T) {
	policy := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowCommands: []string{"echo"},
		MaxExecSec:    0, // Missing timeout
	}

	err := Validate(policy)

	if err == nil {
		t.Errorf("expected error for commands allowed without timeout")
	}
}
