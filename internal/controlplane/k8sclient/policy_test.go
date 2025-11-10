package k8sclient

import (
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestPolicyFromUnstructured(t *testing.T) {
	obj := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "debugcontrol.io/v1",
			"kind":       "Policy",
			"metadata": map[string]interface{}{
				"name": "default-policy",
			},
			"spec": map[string]interface{}{
				"revision": "v1.0.0",
				"roles": []interface{}{
					map[string]interface{}{
						"name":        "admin",
						"description": "Administrator",
						"commands": map[string]interface{}{
							"allow": []interface{}{"*"},
						},
						"logs": map[string]interface{}{
							"allowPaths":        []interface{}{"/**"},
							"allowJournalUnits": []interface{}{"*"},
						},
						"limits": map[string]interface{}{
							"maxExecSec":            int64(300),
							"maxExecBytes":          int64(1048576),
							"maxLogBytes":           int64(1048576),
							"maxLogRateBytesPerSec": int64(1024),
						},
					},
				},
				"roleBindings": []interface{}{
					map[string]interface{}{
						"role": "admin",
						"subjects": []interface{}{
							map[string]interface{}{
								"kind": "Group",
								"name": "cluster-admins",
							},
						},
					},
				},
				"defaultRole":       "admin",
				"emergencyLockdown": false,
			},
		},
	}

	policy, err := policyFromUnstructured(obj)
	if err != nil {
		t.Fatalf("policyFromUnstructured returned error: %v", err)
	}

	if policy.Name != "default-policy" {
		t.Fatalf("expected name default-policy, got %s", policy.Name)
	}
	if policy.Spec.Revision != "v1.0.0" {
		t.Fatalf("expected revision v1.0.0, got %s", policy.Spec.Revision)
	}
	if len(policy.Spec.Roles) != 1 {
		t.Fatalf("expected 1 role, got %d", len(policy.Spec.Roles))
	}
	role := policy.Spec.Roles[0]
	if role.Name != "admin" {
		t.Fatalf("expected role admin, got %s", role.Name)
	}
	if len(role.Commands.Allow) != 1 || role.Commands.Allow[0] != "*" {
		t.Fatalf("unexpected command allow list: %+v", role.Commands.Allow)
	}
	if policy.Spec.DefaultRole != "admin" {
		t.Fatalf("expected default role admin, got %s", policy.Spec.DefaultRole)
	}
}
