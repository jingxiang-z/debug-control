package executor

import (
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
)

// ValidateCommand checks if command is allowed and returns resolved path.
func ValidateCommand(policy *agentv1.PolicyUpdate, command string, args []string) (string, error) {
	// TODO: Check deny_all flag
	// TODO: Check command in allow_commands list
	// TODO: Resolve to absolute path with exec.LookPath
	// TODO: Validate args don't contain shell metacharacters
	return "", nil
}

// ValidateTimeout clamps requested timeout to policy maximum.
func ValidateTimeout(requested uint32, policyMax uint32) uint32 {
	// TODO: Return min(requested, policyMax)
	return 0
}

// ValidateOutputLimit clamps requested output limit to policy maximum.
func ValidateOutputLimit(requested uint64, policyMax uint64) uint64 {
	// TODO: Return min(requested, policyMax)
	return 0
}
