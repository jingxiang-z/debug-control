package k8sclient

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestFromUnstructured(t *testing.T) {
	// Create a test unstructured Machine
	u := &unstructured.Unstructured{}
	u.SetAPIVersion("debugcontrol.io/v1")
	u.SetKind("Machine")
	u.SetName("test-machine-01")
	u.SetLabels(map[string]string{
		"env":    "prod",
		"region": "us-west",
	})

	// Set spec
	spec := map[string]interface{}{
		"policyRef": map[string]interface{}{
			"name": "default-policy",
		},
		"bootstrapTokenRef": "token-123",
	}
	unstructured.SetNestedMap(u.Object, spec, "spec")

	// Set status
	status := map[string]interface{}{
		"phase":           "Healthy",
		"lastHeartbeat":   "2025-10-23T10:00:00Z",
		"agentVersion":    "0.1.0",
		"uptime":          int64(3600),
		"auditQueueDepth": int64(5),
	}
	unstructured.SetNestedMap(u.Object, status, "status")

	// Convert to typed Machine
	machine, err := fromUnstructured(u)
	if err != nil {
		t.Fatalf("fromUnstructured() error = %v", err)
	}

	// Verify fields
	if machine.Name != "test-machine-01" {
		t.Errorf("Name = %q, want %q", machine.Name, "test-machine-01")
	}
	if machine.Labels["env"] != "prod" {
		t.Errorf("Labels[env] = %q, want %q", machine.Labels["env"], "prod")
	}
	if machine.Spec.PolicyRef != "default-policy" {
		t.Errorf("Spec.PolicyRef = %q, want %q", machine.Spec.PolicyRef, "default-policy")
	}
	if machine.Spec.BootstrapTokenRef != "token-123" {
		t.Errorf("Spec.BootstrapTokenRef = %q, want %q", machine.Spec.BootstrapTokenRef, "token-123")
	}
	if machine.Status.Phase != "Healthy" {
		t.Errorf("Status.Phase = %q, want %q", machine.Status.Phase, "Healthy")
	}
	if machine.Status.AgentVersion != "0.1.0" {
		t.Errorf("Status.AgentVersion = %q, want %q", machine.Status.AgentVersion, "0.1.0")
	}
	if machine.Status.Uptime != 3600 {
		t.Errorf("Status.Uptime = %d, want %d", machine.Status.Uptime, 3600)
	}
	if machine.Status.AuditQueueDepth != 5 {
		t.Errorf("Status.AuditQueueDepth = %d, want %d", machine.Status.AuditQueueDepth, 5)
	}
}

func TestToUnstructured(t *testing.T) {
	// Create a typed Machine
	machine := &Machine{
		Name: "test-machine-02",
		Labels: map[string]string{
			"env": "dev",
		},
		Spec: MachineSpec{
			PolicyRef:         "custom-policy",
			BootstrapTokenRef: "token-456",
		},
		Status: MachineStatus{
			Phase:           "Degraded",
			LastHeartbeat:   time.Date(2025, 10, 23, 12, 0, 0, 0, time.UTC),
			AgentVersion:    "0.2.0",
			Uptime:          7200,
			AuditQueueDepth: 10,
		},
	}

	// Convert to unstructured
	u := toUnstructured(machine)

	// Verify fields
	if u.GetName() != "test-machine-02" {
		t.Errorf("Name = %q, want %q", u.GetName(), "test-machine-02")
	}
	if u.GetLabels()["env"] != "dev" {
		t.Errorf("Labels[env] = %q, want %q", u.GetLabels()["env"], "dev")
	}

	// Verify spec
	spec, found, err := unstructured.NestedMap(u.Object, "spec")
	if err != nil || !found {
		t.Fatalf("spec not found: err=%v, found=%v", err, found)
	}
	policyRef, found, _ := unstructured.NestedMap(spec, "policyRef")
	if !found || policyRef["name"] != "custom-policy" {
		t.Errorf("spec.policyRef.name = %v, want %q", policyRef["name"], "custom-policy")
	}
	tokenRef, _ := spec["bootstrapTokenRef"].(string)
	if tokenRef != "token-456" {
		t.Errorf("spec.bootstrapTokenRef = %q, want %q", tokenRef, "token-456")
	}

	// Verify status
	status, found, err := unstructured.NestedMap(u.Object, "status")
	if err != nil || !found {
		t.Fatalf("status not found: err=%v, found=%v", err, found)
	}
	if status["phase"] != "Degraded" {
		t.Errorf("status.phase = %q, want %q", status["phase"], "Degraded")
	}
	if status["agentVersion"] != "0.2.0" {
		t.Errorf("status.agentVersion = %q, want %q", status["agentVersion"], "0.2.0")
	}
}

func TestStatusToMap(t *testing.T) {
	status := MachineStatus{
		Phase:           "Healthy",
		LastHeartbeat:   time.Date(2025, 10, 23, 10, 0, 0, 0, time.UTC),
		AgentVersion:    "0.1.0",
		Uptime:          3600,
		AuditQueueDepth: 5,
		Conditions: []Condition{
			{
				Type:               "Healthy",
				Status:             "True",
				LastTransitionTime: time.Date(2025, 10, 23, 9, 0, 0, 0, time.UTC),
				Reason:             "AgentHealthy",
				Message:            "Agent is responding",
			},
		},
	}

	statusMap := statusToMap(status)

	if statusMap["phase"] != "Healthy" {
		t.Errorf("phase = %q, want %q", statusMap["phase"], "Healthy")
	}
	if statusMap["agentVersion"] != "0.1.0" {
		t.Errorf("agentVersion = %q, want %q", statusMap["agentVersion"], "0.1.0")
	}
	if statusMap["uptime"] != int64(3600) {
		t.Errorf("uptime = %v, want %d", statusMap["uptime"], 3600)
	}
	if statusMap["auditQueueDepth"] != int64(5) {
		t.Errorf("auditQueueDepth = %v, want %d", statusMap["auditQueueDepth"], 5)
	}

	conditions, ok := statusMap["conditions"].([]interface{})
	if !ok {
		t.Fatalf("conditions not found or wrong type")
	}
	if len(conditions) != 1 {
		t.Errorf("len(conditions) = %d, want 1", len(conditions))
	}

	cond := conditions[0].(map[string]interface{})
	if cond["type"] != "Healthy" {
		t.Errorf("condition.type = %q, want %q", cond["type"], "Healthy")
	}
	if cond["status"] != "True" {
		t.Errorf("condition.status = %q, want %q", cond["status"], "True")
	}
}
