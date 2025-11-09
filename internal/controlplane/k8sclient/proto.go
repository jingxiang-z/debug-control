package k8sclient

import (
	apiv1 "github.com/jingxiang-z/debug-control/pkg/proto/api/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ToProto converts an internal Machine to a protobuf Machine.
func (m *Machine) ToProto() *apiv1.Machine {
	return &apiv1.Machine{
		Name:         m.Name,
		Labels:       m.Labels,
		Status:       m.Status.Phase,
		PolicyRev:    m.Spec.PolicyRef,
		UptimeS:      uint64(m.Status.Uptime),
		LastSeen:     timestamppb.New(m.Status.LastHeartbeat),
		AgentVersion: m.Status.AgentVersion,
	}
}

// ToProtoList converts a list of internal Machines to protobuf Machines.
func ToProtoList(machines []Machine) []*apiv1.Machine {
	result := make([]*apiv1.Machine, 0, len(machines))
	for i := range machines {
		result = append(result, machines[i].ToProto())
	}
	return result
}
