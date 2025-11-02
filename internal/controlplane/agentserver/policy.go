package agentserver

import (
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	"google.golang.org/protobuf/proto"
)

// pushPolicyIfStale checks if the agent's policy revision is stale and pushes an update if needed.
// This is called when a Status message is received from the agent.
func (s *Server) pushPolicyIfStale(machineID string, agentPolicyRev string) error {
	s.mu.RLock()
	currentPolicy := clonePolicyUpdate(s.defaultPolicy)
	s.mu.RUnlock()

	if currentPolicy == nil {
		s.logger.Warn("no policy available to push", "machine", machineID)
		return nil
	}

	// Check if agent's revision matches current policy
	if agentPolicyRev == currentPolicy.GetRevision() {
		s.logger.Debug("agent policy is current", "machine", machineID, "revision", agentPolicyRev)
		return nil
	}

	// Agent has stale or missing policy, push the current policy
	s.logger.Info("pushing policy update to agent",
		"machine", machineID,
		"agent_rev", agentPolicyRev,
		"current_rev", currentPolicy.GetRevision(),
	)

	policyMsg := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_PolicyUpdate{
			PolicyUpdate: currentPolicy,
		},
	}

	return s.SendToAgent(machineID, policyMsg)
}

// UpdatePolicy updates the server's default policy and broadcasts it to all connected agents.
// This method is called by a policy controller when Policy CRDs change.
func (s *Server) UpdatePolicy(policy *agentv1.PolicyUpdate) error {
	if policy == nil {
		s.logger.Warn("attempted to update with nil policy")
		return nil
	}

	s.mu.Lock()
	s.defaultPolicy = clonePolicyUpdate(policy)
	s.mu.Unlock()

	s.logger.Info("policy updated, broadcasting to agents", "revision", policy.GetRevision())

	// Broadcast to all connected agents
	return s.BroadcastPolicyUpdate(policy)
}

// BroadcastPolicyUpdate sends a policy update to all connected agents.
func (s *Server) BroadcastPolicyUpdate(policy *agentv1.PolicyUpdate) error {
	policyMsg := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_PolicyUpdate{
			PolicyUpdate: clonePolicyUpdate(policy),
		},
	}

	s.mu.RLock()
	agents := make([]string, 0, len(s.agents))
	for machineID := range s.agents {
		agents = append(agents, machineID)
	}
	s.mu.RUnlock()

	s.logger.Info("broadcasting policy to agents", "count", len(agents), "revision", policy.GetRevision())

	for _, machineID := range agents {
		if err := s.SendToAgent(machineID, policyMsg); err != nil {
			s.logger.Warn("failed to send policy to agent",
				"machine", machineID,
				"err", err,
			)
			// Continue broadcasting to other agents even if one fails
		}
	}

	return nil
}

// clonePolicyUpdate creates a deep copy of a policy update.
func clonePolicyUpdate(in *agentv1.PolicyUpdate) *agentv1.PolicyUpdate {
	if in == nil {
		return nil
	}

	cloned := proto.Clone(in)
	policy, ok := cloned.(*agentv1.PolicyUpdate)
	if !ok {
		return nil
	}
	return policy
}
