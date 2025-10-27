package agentserver

import (
	"context"

	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// GetPolicy returns the current policy snapshot for an agent.
func (s *Server) GetPolicy(ctx context.Context, req *agentv1.PolicyGetReq) (*agentv1.PolicySnapshot, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request must not be nil")
	}

	s.logger.Debug("policy requested", "have_rev", req.GetHaveRev())

	s.mu.RLock()
	defer s.mu.RUnlock()

	return clonePolicy(s.defaultPolicy), nil
}

// clonePolicy creates a deep copy of a policy snapshot.
func clonePolicy(in *agentv1.PolicySnapshot) *agentv1.PolicySnapshot {
	if in == nil {
		return nil
	}

	cloned := proto.Clone(in)
	policy, ok := cloned.(*agentv1.PolicySnapshot)
	if !ok {
		return nil
	}
	return policy
}
