package policy

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jingxiang-z/debug-control/internal/auth"
	"github.com/jingxiang-z/debug-control/internal/controlplane/k8sclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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

func TestAuthorizeExecAllowsWhenCommandListed(t *testing.T) {
	machineClient := &fakeMachineClient{
		machines: map[string]*k8sclient.Machine{
			"machine-a": {Name: "machine-a", Spec: k8sclient.MachineSpec{PolicyRef: "team-a"}},
		},
	}
	policyClient := &fakePolicyClient{
		policies: map[string]*k8sclient.Policy{
			"team-a": {
				Name: "team-a",
				Spec: k8sclient.PolicySpec{
					Revision: "rev-1",
					Roles: []k8sclient.PolicyRole{
						{
							Name: "developer",
							Commands: k8sclient.PolicyCommandRules{
								Allow: []string{"ps", "top"},
							},
							Limits: k8sclient.PolicyLimits{
								MaxExecSec:   60,
								MaxExecBytes: 1024,
							},
						},
					},
					DefaultRole: "developer",
				},
			},
		},
	}

	eval, err := New(Config{
		MachineClient: machineClient,
		PolicyClient:  policyClient,
	})
	if err != nil {
		t.Fatalf("New evaluator failed: %v", err)
	}

	decision, err := eval.AuthorizeExec(context.Background(), &auth.Claims{Username: "alice@example.com"}, ExecRequest{
		MachineID:      "machine-a",
		Command:        "top",
		TimeoutSec:     600,
		MaxOutputBytes: 4096,
	})
	if err != nil {
		t.Fatalf("AuthorizeExec returned error: %v", err)
	}
	if decision.Role != "developer" {
		t.Fatalf("expected role developer, got %s", decision.Role)
	}
	if decision.Actor != "alice@example.com" {
		t.Fatalf("expected actor alice@example.com, got %s", decision.Actor)
	}
	if decision.PolicyRevision != "rev-1" {
		t.Fatalf("expected policy revision rev-1, got %s", decision.PolicyRevision)
	}
	if decision.TimeoutSec != 60 {
		t.Fatalf("expected timeout 60, got %d", decision.TimeoutSec)
	}
	if decision.MaxOutputBytes != 1024 {
		t.Fatalf("expected max bytes 1024, got %d", decision.MaxOutputBytes)
	}
}

func TestAuthorizeExecDeniesUnknownCommand(t *testing.T) {
	machineClient := &fakeMachineClient{
		machines: map[string]*k8sclient.Machine{
			"machine-a": {Name: "machine-a", Spec: k8sclient.MachineSpec{PolicyRef: "team-a"}},
		},
	}
	policyClient := &fakePolicyClient{
		policies: map[string]*k8sclient.Policy{
			"team-a": {
				Name: "team-a",
				Spec: k8sclient.PolicySpec{
					Revision: "rev-1",
					Roles: []k8sclient.PolicyRole{
						{
							Name: "developer",
							Commands: k8sclient.PolicyCommandRules{
								Allow: []string{"ps"},
							},
							Limits: k8sclient.PolicyLimits{
								MaxExecSec:   10,
								MaxExecBytes: 512,
							},
						},
					},
					DefaultRole: "developer",
				},
			},
		},
	}

	eval, err := New(Config{
		MachineClient: machineClient,
		PolicyClient:  policyClient,
	})
	if err != nil {
		t.Fatalf("New evaluator failed: %v", err)
	}

	_, err = eval.AuthorizeExec(context.Background(), nil, ExecRequest{
		MachineID: "machine-a",
		Command:   "rm",
	})
	if err == nil {
		t.Fatal("expected error for disallowed command")
	}
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied, got %v", status.Code(err))
	}
}

func TestAuthorizeExecPrefersRoleBindingOverDefault(t *testing.T) {
	machineClient := &fakeMachineClient{
		machines: map[string]*k8sclient.Machine{
			"machine-a": {Name: "machine-a", Spec: k8sclient.MachineSpec{PolicyRef: "team-a"}},
		},
	}
	policyClient := &fakePolicyClient{
		policies: map[string]*k8sclient.Policy{
			"team-a": {
				Name: "team-a",
				Spec: k8sclient.PolicySpec{
					Revision: "rev-2",
					Roles: []k8sclient.PolicyRole{
						{
							Name: "admin",
							Commands: k8sclient.PolicyCommandRules{
								Allow: []string{"*"},
							},
							Limits: k8sclient.PolicyLimits{
								MaxExecSec:   120,
								MaxExecBytes: 2048,
							},
						},
						{
							Name: "developer",
							Commands: k8sclient.PolicyCommandRules{
								Allow: []string{"ps"},
							},
							Limits: k8sclient.PolicyLimits{
								MaxExecSec:   30,
								MaxExecBytes: 256,
							},
						},
					},
					RoleBindings: []k8sclient.PolicyRoleBinding{
						{
							Role: "admin",
							Subjects: []k8sclient.PolicySubject{
								{Kind: "User", Name: "carol"},
							},
						},
					},
					DefaultRole: "developer",
				},
			},
		},
	}

	eval, err := New(Config{
		MachineClient: machineClient,
		PolicyClient:  policyClient,
	})
	if err != nil {
		t.Fatalf("New evaluator failed: %v", err)
	}

	decision, err := eval.AuthorizeExec(context.Background(), &auth.Claims{Username: "carol"}, ExecRequest{
		MachineID: "machine-a",
		Command:   "tcpdump",
	})
	if err != nil {
		t.Fatalf("AuthorizeExec returned error: %v", err)
	}
	if decision.Role != "admin" {
		t.Fatalf("expected admin role from binding, got %s", decision.Role)
	}
	if decision.TimeoutSec != 120 {
		t.Fatalf("expected timeout 120, got %d", decision.TimeoutSec)
	}
	if decision.MaxOutputBytes != 2048 {
		t.Fatalf("expected max bytes 2048, got %d", decision.MaxOutputBytes)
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
