package policy

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jingxiang-z/debug-control/internal/controlplane/k8sclient"
)

func TestPolicyForMachineUsesMachineRef(t *testing.T) {
	machineClient := &fakeMachineClient{
		machines: map[string]*k8sclient.Machine{
			"machine-a": {Name: "machine-a", Spec: k8sclient.MachineSpec{PolicyRef: "team-a"}},
		},
	}
	policyClient := &fakePolicyClient{
		policies: map[string]*k8sclient.Policy{
			"team-a": {Name: "team-a", Spec: k8sclient.PolicySpec{Revision: "rev-a"}},
		},
	}

	eval, err := New(Config{
		MachineClient: machineClient,
		PolicyClient:  policyClient,
	})
	if err != nil {
		t.Fatalf("New evaluator failed: %v", err)
	}

	policy, err := eval.PolicyForMachine(context.Background(), "machine-a")
	if err != nil {
		t.Fatalf("PolicyForMachine returned error: %v", err)
	}
	if policy.Spec.Revision != "rev-a" {
		t.Fatalf("expected revision rev-a, got %s", policy.Spec.Revision)
	}
}

func TestPolicyForMachineFallsBackToDefault(t *testing.T) {
	machineClient := &fakeMachineClient{
		machines: map[string]*k8sclient.Machine{
			"machine-b": {Name: "machine-b"},
		},
	}
	policyClient := &fakePolicyClient{
		policies: map[string]*k8sclient.Policy{
			"default": {Name: "default", Spec: k8sclient.PolicySpec{Revision: "rev-default"}},
		},
	}

	eval, err := New(Config{
		MachineClient:     machineClient,
		PolicyClient:      policyClient,
		DefaultPolicyName: "default",
	})
	if err != nil {
		t.Fatalf("New evaluator failed: %v", err)
	}

	policy, err := eval.PolicyForMachine(context.Background(), "machine-b")
	if err != nil {
		t.Fatalf("PolicyForMachine returned error: %v", err)
	}
	if policy.Name != "default" {
		t.Fatalf("expected default policy, got %s", policy.Name)
	}
}

func TestPolicyResolverCachesResults(t *testing.T) {
	machineClient := &fakeMachineClient{
		machines: map[string]*k8sclient.Machine{
			"machine-c": {Name: "machine-c", Spec: k8sclient.MachineSpec{PolicyRef: "team-c"}},
		},
	}
	policyClient := &fakePolicyClient{
		policies: map[string]*k8sclient.Policy{
			"team-c": {Name: "team-c", Spec: k8sclient.PolicySpec{Revision: "rev-c"}},
		},
	}

	eval, err := New(Config{
		MachineClient: machineClient,
		PolicyClient:  policyClient,
		CacheTTL:      time.Minute,
	})
	if err != nil {
		t.Fatalf("New evaluator failed: %v", err)
	}

	if _, err := eval.PolicyForMachine(context.Background(), "machine-c"); err != nil {
		t.Fatalf("first PolicyForMachine call failed: %v", err)
	}
	if _, err := eval.PolicyForMachine(context.Background(), "machine-c"); err != nil {
		t.Fatalf("second PolicyForMachine call failed: %v", err)
	}

	if policyClient.getCount != 1 {
		t.Fatalf("expected policy client Get to be called once, got %d", policyClient.getCount)
	}
}

type fakeMachineClient struct {
	machines map[string]*k8sclient.Machine
}

func (f *fakeMachineClient) List(ctx context.Context, opts k8sclient.ListOptions) (*k8sclient.MachineList, error) {
	return nil, errors.New("not implemented")
}

func (f *fakeMachineClient) Get(ctx context.Context, name string) (*k8sclient.Machine, error) {
	m, ok := f.machines[name]
	if !ok {
		return nil, errors.New("not found")
	}
	return m, nil
}

func (f *fakeMachineClient) Create(ctx context.Context, machine *k8sclient.Machine) (*k8sclient.Machine, error) {
	return nil, errors.New("not implemented")
}

func (f *fakeMachineClient) UpdateStatus(ctx context.Context, name string, status k8sclient.MachineStatus) error {
	return errors.New("not implemented")
}

type fakePolicyClient struct {
	policies map[string]*k8sclient.Policy
	getCount int
}

func (f *fakePolicyClient) List(ctx context.Context, opts k8sclient.ListOptions) (*k8sclient.PolicyList, error) {
	return nil, errors.New("not implemented")
}

func (f *fakePolicyClient) Get(ctx context.Context, name string) (*k8sclient.Policy, error) {
	f.getCount++
	p, ok := f.policies[name]
	if !ok {
		return nil, errors.New("not found")
	}
	return p, nil
}
