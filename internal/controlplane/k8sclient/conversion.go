package k8sclient

import (
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// fromUnstructured converts an unstructured Machine to a typed Machine.
func fromUnstructured(u *unstructured.Unstructured) (*Machine, error) {
	machine := &Machine{
		Name:   u.GetName(),
		Labels: u.GetLabels(),
	}

	// Parse createdAt
	machine.CreatedAt = u.GetCreationTimestamp().Time

	// Parse spec
	spec, err := parseSpec(u)
	if err != nil {
		return nil, fmt.Errorf("failed to parse spec: %w", err)
	}
	machine.Spec = spec

	// Parse status
	status, err := parseStatus(u)
	if err != nil {
		return nil, fmt.Errorf("failed to parse status: %w", err)
	}
	machine.Status = status

	return machine, nil
}

// parseSpec extracts the spec field from unstructured.
func parseSpec(u *unstructured.Unstructured) (MachineSpec, error) {
	spec := MachineSpec{}

	specMap, found, err := unstructured.NestedMap(u.Object, "spec")
	if err != nil {
		return spec, err
	}
	if !found {
		return spec, nil
	}

	// Extract policyRef
	if policyRef, found, _ := unstructured.NestedMap(specMap, "policyRef"); found {
		if name, ok := policyRef["name"].(string); ok {
			spec.PolicyRef = name
		}
	}

	// Extract bootstrapTokenRef
	if tokenRef, ok := specMap["bootstrapTokenRef"].(string); ok {
		spec.BootstrapTokenRef = tokenRef
	}

	return spec, nil
}

// parseStatus extracts the status field from unstructured.
func parseStatus(u *unstructured.Unstructured) (MachineStatus, error) {
	status := MachineStatus{}

	statusMap, found, err := unstructured.NestedMap(u.Object, "status")
	if err != nil {
		return status, err
	}
	if !found {
		return status, nil
	}

	// Extract phase
	if phase, ok := statusMap["phase"].(string); ok {
		status.Phase = phase
	}

	// Extract lastHeartbeat
	if lastHeartbeatStr, ok := statusMap["lastHeartbeat"].(string); ok {
		if t, err := time.Parse(time.RFC3339, lastHeartbeatStr); err == nil {
			status.LastHeartbeat = t
		}
	}

	// Extract agentVersion
	if version, ok := statusMap["agentVersion"].(string); ok {
		status.AgentVersion = version
	}

	// Extract uptime
	if uptime, ok := statusMap["uptime"].(int64); ok {
		status.Uptime = uint32(uptime)
	}

	// Extract auditQueueDepth
	if depth, ok := statusMap["auditQueueDepth"].(int64); ok {
		status.AuditQueueDepth = uint32(depth)
	}

	// Extract conditions
	if conditionsRaw, found, _ := unstructured.NestedSlice(statusMap, "conditions"); found {
		for _, condRaw := range conditionsRaw {
			if condMap, ok := condRaw.(map[string]interface{}); ok {
				cond := parseCondition(condMap)
				status.Conditions = append(status.Conditions, cond)
			}
		}
	}

	return status, nil
}

// parseCondition extracts a Condition from a map.
func parseCondition(m map[string]interface{}) Condition {
	cond := Condition{}

	if typ, ok := m["type"].(string); ok {
		cond.Type = typ
	}
	if status, ok := m["status"].(string); ok {
		cond.Status = status
	}
	if reason, ok := m["reason"].(string); ok {
		cond.Reason = reason
	}
	if message, ok := m["message"].(string); ok {
		cond.Message = message
	}
	if transitionStr, ok := m["lastTransitionTime"].(string); ok {
		if t, err := time.Parse(time.RFC3339, transitionStr); err == nil {
			cond.LastTransitionTime = t
		}
	}

	return cond
}

// toUnstructured converts a typed Machine to an unstructured Machine.
func toUnstructured(m *Machine) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetAPIVersion("debugcontrol.io/v1")
	u.SetKind("Machine")
	u.SetName(m.Name)
	u.SetLabels(m.Labels)

	// Set spec
	spec := make(map[string]interface{})
	if m.Spec.PolicyRef != "" {
		spec["policyRef"] = map[string]interface{}{
			"name": m.Spec.PolicyRef,
		}
	}
	if m.Spec.BootstrapTokenRef != "" {
		spec["bootstrapTokenRef"] = m.Spec.BootstrapTokenRef
	}
	if len(spec) > 0 {
		unstructured.SetNestedMap(u.Object, spec, "spec")
	}

	// Set status
	statusMap := statusToMap(m.Status)
	if len(statusMap) > 0 {
		unstructured.SetNestedMap(u.Object, statusMap, "status")
	}

	return u
}

// statusToMap converts MachineStatus to a map for unstructured storage.
func statusToMap(status MachineStatus) map[string]interface{} {
	statusMap := make(map[string]interface{})

	if status.Phase != "" {
		statusMap["phase"] = status.Phase
	}
	if !status.LastHeartbeat.IsZero() {
		statusMap["lastHeartbeat"] = status.LastHeartbeat.Format(time.RFC3339)
	}
	if status.AgentVersion != "" {
		statusMap["agentVersion"] = status.AgentVersion
	}
	if status.Uptime > 0 {
		statusMap["uptime"] = int64(status.Uptime)
	}
	if status.AuditQueueDepth > 0 {
		statusMap["auditQueueDepth"] = int64(status.AuditQueueDepth)
	}

	// Convert conditions
	if len(status.Conditions) > 0 {
		conditionsSlice := make([]interface{}, 0, len(status.Conditions))
		for _, cond := range status.Conditions {
			condMap := make(map[string]interface{})
			if cond.Type != "" {
				condMap["type"] = cond.Type
			}
			if cond.Status != "" {
				condMap["status"] = cond.Status
			}
			if cond.Reason != "" {
				condMap["reason"] = cond.Reason
			}
			if cond.Message != "" {
				condMap["message"] = cond.Message
			}
			if !cond.LastTransitionTime.IsZero() {
				condMap["lastTransitionTime"] = cond.LastTransitionTime.Format(time.RFC3339)
			}
			conditionsSlice = append(conditionsSlice, condMap)
		}
		statusMap["conditions"] = conditionsSlice
	}

	return statusMap
}
