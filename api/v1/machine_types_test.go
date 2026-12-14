package v1

import (
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
)

func TestMachineDecodingAndDeepCopy(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if _, err := scheme.New(GroupVersion.WithKind("MachineList")); err != nil {
		t.Fatal(err)
	}

	data := []byte(`apiVersion: sreplane.io/v1
kind: Machine
status:
  lastHeartbeat: "2026-01-01T00:00:00Z"
  conditions:
    - type: Ready
`)
	decoder := serializer.NewCodecFactory(scheme, serializer.EnableStrict).UniversalDeserializer()
	obj, _, err := decoder.Decode(data, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	m, ok := obj.(*Machine)
	if !ok {
		t.Fatalf("decoded %T, expected *Machine", obj)
	}
	if m.Status.LastHeartbeat == nil || len(m.Status.Conditions) == 0 {
		t.Fatal("missing heartbeat or conditions")
	}
	copy := m.DeepCopy()
	copy.Status.LastHeartbeat = nil
	copy.Status.Conditions[0].Type = "different"
	if m.Status.LastHeartbeat == nil || m.Status.Conditions[0].Type == "different" {
		t.Fatal("DeepCopy shared nested fields with the original machine")
	}
}
