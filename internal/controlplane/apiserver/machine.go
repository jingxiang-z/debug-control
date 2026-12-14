package apiserver

import (
	srev1 "github.com/jingxiang-z/sreplane/api/v1"
	apiv1 "github.com/jingxiang-z/sreplane/pkg/proto/api/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Expose only inventory fields from the Kubernetes resource.
func machineToProto(m *srev1.Machine) *apiv1.Machine {
	result := &apiv1.Machine{
		Name:         m.Name,
		Labels:       m.Labels,
		Status:       m.Status.Phase,
		UptimeS:      uint64(max(0, m.Status.Uptime)),
		AgentVersion: m.Status.AgentVersion,
	}
	if !m.Status.LastHeartbeat.IsZero() {
		result.LastSeen = timestamppb.New(m.Status.LastHeartbeat.Time)
	}
	return result
}

func machinesToProto(machines []srev1.Machine) []*apiv1.Machine {
	result := make([]*apiv1.Machine, len(machines))
	for i := range machines {
		result[i] = machineToProto(&machines[i])
	}
	return result
}
