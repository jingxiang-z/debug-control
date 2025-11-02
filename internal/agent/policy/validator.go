package policy

import (
	"fmt"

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
