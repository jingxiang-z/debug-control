package policy

import (
	"context"
	"strings"
	"testing"

	"github.com/jingxiang-z/debug-control/internal/auth"
	"github.com/jingxiang-z/debug-control/internal/controlplane/k8sclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestAuthorization provides comprehensive test coverage for both exec and logs authorization
func TestAuthorization(t *testing.T) {
	// Define a realistic policy with multiple roles
	testPolicy := &k8sclient.Policy{
		Name: "test-policy",
		Spec: k8sclient.PolicySpec{
			Revision: "v1.0.0",
			Roles: []k8sclient.PolicyRole{
				{
					Name:        "admin",
					Description: "Full access",
					Commands: k8sclient.PolicyCommandRules{
						Allow: []string{"*"},
					},
					Logs: k8sclient.PolicyLogRules{
						AllowPaths:        []string{"/**"},
						AllowJournalUnits: []string{"*"},
					},
					Limits: k8sclient.PolicyLimits{
						MaxExecSec:            300,
						MaxExecBytes:          104857600,
						MaxLogBytes:           104857600,
						MaxLogRateBytesPerSec: 10485760,
					},
				},
				{
					Name:        "poweruser",
					Description: "SRE access",
					Commands: k8sclient.PolicyCommandRules{
						Allow: []string{"dmesg", "ps", "top", "strace", "perf", "netstat", "docker", "kubectl"},
					},
					Logs: k8sclient.PolicyLogRules{
						AllowPaths:        []string{"/var/log/**", "/app/logs/**"},
						AllowJournalUnits: []string{"*"},
					},
					Limits: k8sclient.PolicyLimits{
						MaxExecSec:            120,
						MaxExecBytes:          52428800,
						MaxLogBytes:           52428800,
						MaxLogRateBytesPerSec: 5242880,
					},
				},
				{
					Name:        "developer",
					Description: "Read-only access",
					Commands: k8sclient.PolicyCommandRules{
						Allow: []string{"ps", "top", "cat", "tail", "grep"},
					},
					Logs: k8sclient.PolicyLogRules{
						AllowPaths:        []string{"/app/logs/**"},
						AllowJournalUnits: []string{"myapp.service"},
					},
					Limits: k8sclient.PolicyLimits{
						MaxExecSec:            60,
						MaxExecBytes:          10485760,
						MaxLogBytes:           10485760,
						MaxLogRateBytesPerSec: 1048576,
					},
				},
			},
			RoleBindings: []k8sclient.PolicyRoleBinding{
				{
					Role: "admin",
					Subjects: []k8sclient.PolicySubject{
						{Kind: "User", Name: "alice"},
						{Kind: "Group", Name: "admins"},
					},
				},
				{
					Role: "poweruser",
					Subjects: []k8sclient.PolicySubject{
						{Kind: "User", Name: "bob"},
						{Kind: "Group", Name: "sre-team"},
					},
				},
				{
					Role: "developer",
					Subjects: []k8sclient.PolicySubject{
						{Kind: "User", Name: "charlie"},
						{Kind: "Group", Name: "developers"},
					},
				},
			},
			DefaultRole: "developer",
		},
	}

	// Create evaluator with test policy
	eval := createTestEvaluator(t, testPolicy)

	t.Run("Exec Authorization", func(t *testing.T) {
		testExecAuthorization(t, eval, testPolicy)
	})

	t.Run("Logs Authorization", func(t *testing.T) {
		testLogsAuthorization(t, eval, testPolicy)
	})

	t.Run("Emergency Lockdown", func(t *testing.T) {
		testEmergencyLockdown(t)
	})

	t.Run("Role Resolution", func(t *testing.T) {
		testRoleResolution(t)
	})
}

func testExecAuthorization(t *testing.T, eval *Evaluator, policy *k8sclient.Policy) {
	tests := []struct {
		name        string
		claims      *auth.Claims
		req         ExecRequest
		wantErr     bool
		wantCode    codes.Code
		wantRole    string
		errContains string
	}{
		{
			name:   "admin can execute any command",
			claims: &auth.Claims{Username: "alice"},
			req: ExecRequest{
				MachineID:      "test-machine",
				Command:        "tcpdump",
				TimeoutSec:     60,
				MaxOutputBytes: 1000000,
			},
			wantRole: "admin",
		},
		{
			name:   "poweruser can execute allowed commands",
			claims: &auth.Claims{Username: "bob"},
			req: ExecRequest{
				MachineID:      "test-machine",
				Command:        "ps",
				TimeoutSec:     60,
				MaxOutputBytes: 1000000,
			},
			wantRole: "poweruser",
		},
		{
			name:   "poweruser denied unauthorized command",
			claims: &auth.Claims{Username: "bob"},
			req: ExecRequest{
				MachineID:      "test-machine",
				Command:        "rm",
				TimeoutSec:     60,
				MaxOutputBytes: 1000000,
			},
			wantErr:     true,
			wantCode:    codes.PermissionDenied,
			errContains: "not permitted",
		},
		{
			name:   "developer can execute safe commands",
			claims: &auth.Claims{Username: "charlie"},
			req: ExecRequest{
				MachineID:      "test-machine",
				Command:        "ps",
				TimeoutSec:     30,
				MaxOutputBytes: 1000000,
			},
			wantRole: "developer",
		},
		{
			name:   "developer denied dangerous commands",
			claims: &auth.Claims{Username: "charlie"},
			req: ExecRequest{
				MachineID:      "test-machine",
				Command:        "strace",
				TimeoutSec:     30,
				MaxOutputBytes: 1000000,
			},
			wantErr:     true,
			wantCode:    codes.PermissionDenied,
			errContains: "not permitted",
		},
		{
			name:   "timeout clamped to role limit",
			claims: &auth.Claims{Username: "charlie"},
			req: ExecRequest{
				MachineID:      "test-machine",
				Command:        "ps",
				TimeoutSec:     300, // Exceeds developer limit of 60
				MaxOutputBytes: 1000000,
			},
			wantRole: "developer",
		},
		{
			name:   "output bytes clamped to role limit",
			claims: &auth.Claims{Username: "charlie"},
			req: ExecRequest{
				MachineID:      "test-machine",
				Command:        "ps",
				TimeoutSec:     30,
				MaxOutputBytes: 100000000, // Exceeds developer limit
			},
			wantRole: "developer",
		},
		{
			name:   "group membership grants role",
			claims: &auth.Claims{Username: "david", Groups: []string{"sre-team"}},
			req: ExecRequest{
				MachineID:      "test-machine",
				Command:        "netstat",
				TimeoutSec:     60,
				MaxOutputBytes: 1000000,
			},
			wantRole: "poweruser",
		},
		{
			name:   "default role when no binding matches",
			claims: &auth.Claims{Username: "unknown-user"},
			req: ExecRequest{
				MachineID:      "test-machine",
				Command:        "ps",
				TimeoutSec:     30,
				MaxOutputBytes: 1000000,
			},
			wantRole: "developer",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authz, err := eval.AuthorizeExec(context.Background(), tt.claims, tt.req)

			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error but got none")
				}
				if code := status.Code(err); code != tt.wantCode {
					t.Errorf("expected code %v, got %v", tt.wantCode, code)
				}
				if tt.errContains != "" && !strings.Contains(err.Error(), tt.errContains) {
					t.Errorf("expected error to contain %q, got %q", tt.errContains, err.Error())
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if authz.Role != tt.wantRole {
				t.Errorf("expected role %q, got %q", tt.wantRole, authz.Role)
			}

			if authz.PolicyRevision != policy.Spec.Revision {
				t.Errorf("expected policy revision %q, got %q", policy.Spec.Revision, authz.PolicyRevision)
			}

			// Verify limits are applied
			role := findRole(policy.Spec.Roles, authz.Role)
			if role != nil {
				if authz.TimeoutSec > uint32(role.Limits.MaxExecSec) {
					t.Errorf("timeout %d exceeds role limit %d", authz.TimeoutSec, role.Limits.MaxExecSec)
				}
				if authz.MaxOutputBytes > uint64(role.Limits.MaxExecBytes) {
					t.Errorf("max bytes %d exceeds role limit %d", authz.MaxOutputBytes, role.Limits.MaxExecBytes)
				}
			}
		})
	}
}

func testLogsAuthorization(t *testing.T, eval *Evaluator, policy *k8sclient.Policy) {
	tests := []struct {
		name        string
		claims      *auth.Claims
		req         LogsRequest
		wantErr     bool
		wantCode    codes.Code
		wantRole    string
		errContains string
	}{
		{
			name:   "admin can access any log path",
			claims: &auth.Claims{Username: "alice"},
			req: LogsRequest{
				MachineID: "test-machine",
				FilePath:  "/var/log/syslog",
				MaxBytes:  10000000,
			},
			wantRole: "admin",
		},
		{
			name:   "admin can access any journal unit",
			claims: &auth.Claims{Username: "alice"},
			req: LogsRequest{
				MachineID:   "test-machine",
				JournalUnit: "sshd.service",
				MaxBytes:    10000000,
			},
			wantRole: "admin",
		},
		{
			name:   "poweruser can access system logs",
			claims: &auth.Claims{Username: "bob"},
			req: LogsRequest{
				MachineID: "test-machine",
				FilePath:  "/var/log/nginx/access.log",
				MaxBytes:  5000000,
			},
			wantRole: "poweruser",
		},
		{
			name:   "poweruser can access application logs",
			claims: &auth.Claims{Username: "bob"},
			req: LogsRequest{
				MachineID: "test-machine",
				FilePath:  "/app/logs/service.log",
				MaxBytes:  5000000,
			},
			wantRole: "poweruser",
		},
		{
			name:   "poweruser denied access to other paths",
			claims: &auth.Claims{Username: "bob"},
			req: LogsRequest{
				MachineID: "test-machine",
				FilePath:  "/etc/shadow",
				MaxBytes:  5000000,
			},
			wantErr:     true,
			wantCode:    codes.PermissionDenied,
			errContains: "not permitted",
		},
		{
			name:   "developer can access app logs",
			claims: &auth.Claims{Username: "charlie"},
			req: LogsRequest{
				MachineID: "test-machine",
				FilePath:  "/app/logs/debug.log",
				MaxBytes:  1000000,
			},
			wantRole: "developer",
		},
		{
			name:   "developer denied system logs",
			claims: &auth.Claims{Username: "charlie"},
			req: LogsRequest{
				MachineID: "test-machine",
				FilePath:  "/var/log/syslog",
				MaxBytes:  1000000,
			},
			wantErr:     true,
			wantCode:    codes.PermissionDenied,
			errContains: "not permitted",
		},
		{
			name:   "developer can access allowed journal unit",
			claims: &auth.Claims{Username: "charlie"},
			req: LogsRequest{
				MachineID:   "test-machine",
				JournalUnit: "myapp.service",
				MaxBytes:    1000000,
			},
			wantRole: "developer",
		},
		{
			name:   "developer denied other journal units",
			claims: &auth.Claims{Username: "charlie"},
			req: LogsRequest{
				MachineID:   "test-machine",
				JournalUnit: "nginx.service",
				MaxBytes:    1000000,
			},
			wantErr:     true,
			wantCode:    codes.PermissionDenied,
			errContains: "not permitted",
		},
		{
			name:   "bytes clamped to role limit",
			claims: &auth.Claims{Username: "charlie"},
			req: LogsRequest{
				MachineID:   "test-machine",
				JournalUnit: "myapp.service",
				MaxBytes:    100000000, // Exceeds developer limit
			},
			wantRole: "developer",
		},
		{
			name:   "group membership grants log access",
			claims: &auth.Claims{Username: "eve", Groups: []string{"admins"}},
			req: LogsRequest{
				MachineID: "test-machine",
				FilePath:  "/var/log/auth.log",
				MaxBytes:  10000000,
			},
			wantRole: "admin",
		},
		{
			name:   "error when both file and journal specified",
			claims: &auth.Claims{Username: "alice"},
			req: LogsRequest{
				MachineID:   "test-machine",
				FilePath:    "/var/log/app.log",
				JournalUnit: "app.service",
				MaxBytes:    10000000,
			},
			wantErr:     true,
			wantCode:    codes.InvalidArgument,
			errContains: "mutually exclusive",
		},
		{
			name:   "error when neither file nor journal specified",
			claims: &auth.Claims{Username: "alice"},
			req: LogsRequest{
				MachineID: "test-machine",
				MaxBytes:  10000000,
			},
			wantErr:     true,
			wantCode:    codes.InvalidArgument,
			errContains: "must be specified",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authz, err := eval.AuthorizeLogs(context.Background(), tt.claims, tt.req)

			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error but got none")
				}
				if code := status.Code(err); code != tt.wantCode {
					t.Errorf("expected code %v, got %v", tt.wantCode, code)
				}
				if tt.errContains != "" && !strings.Contains(err.Error(), tt.errContains) {
					t.Errorf("expected error to contain %q, got %q", tt.errContains, err.Error())
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if authz.Role != tt.wantRole {
				t.Errorf("expected role %q, got %q", tt.wantRole, authz.Role)
			}

			if authz.PolicyRevision != policy.Spec.Revision {
				t.Errorf("expected policy revision %q, got %q", policy.Spec.Revision, authz.PolicyRevision)
			}

			// Verify limits are applied
			role := findRole(policy.Spec.Roles, authz.Role)
			if role != nil {
				if authz.MaxBytes > uint64(role.Limits.MaxLogBytes) {
					t.Errorf("max bytes %d exceeds role limit %d", authz.MaxBytes, role.Limits.MaxLogBytes)
				}
			}
		})
	}
}

func testEmergencyLockdown(t *testing.T) {
	lockdownPolicy := &k8sclient.Policy{
		Name: "lockdown-policy",
		Spec: k8sclient.PolicySpec{
			Revision:          "v1.0.0",
			EmergencyLockdown: true,
			Roles: []k8sclient.PolicyRole{
				{
					Name: "admin",
					Commands: k8sclient.PolicyCommandRules{
						Allow: []string{"*"},
					},
					Logs: k8sclient.PolicyLogRules{
						AllowPaths:        []string{"/**"},
						AllowJournalUnits: []string{"*"},
					},
					Limits: k8sclient.PolicyLimits{
						MaxExecSec:            300,
						MaxExecBytes:          104857600,
						MaxLogBytes:           104857600,
						MaxLogRateBytesPerSec: 10485760,
					},
				},
			},
			RoleBindings: []k8sclient.PolicyRoleBinding{
				{Role: "admin", Subjects: []k8sclient.PolicySubject{{Kind: "User", Name: "alice"}}},
			},
		},
	}

	eval := createTestEvaluator(t, lockdownPolicy)
	claims := &auth.Claims{Username: "alice"}

	t.Run("lockdown blocks exec", func(t *testing.T) {
		_, err := eval.AuthorizeExec(context.Background(), claims, ExecRequest{
			MachineID: "test-machine",
			Command:   "ps",
		})
		if err == nil {
			t.Fatal("expected lockdown to block exec")
		}
		if !strings.Contains(err.Error(), "lockdown") {
			t.Errorf("expected lockdown error, got: %v", err)
		}
	})

	t.Run("lockdown blocks logs", func(t *testing.T) {
		_, err := eval.AuthorizeLogs(context.Background(), claims, LogsRequest{
			MachineID: "test-machine",
			FilePath:  "/var/log/app.log",
		})
		if err == nil {
			t.Fatal("expected lockdown to block logs")
		}
		if !strings.Contains(err.Error(), "lockdown") {
			t.Errorf("expected lockdown error, got: %v", err)
		}
	})
}

func testRoleResolution(t *testing.T) {
	policy := &k8sclient.Policy{
		Name: "role-test-policy",
		Spec: k8sclient.PolicySpec{
			Revision: "v1.0.0",
			Roles: []k8sclient.PolicyRole{
				{
					Name: "admin",
					Commands: k8sclient.PolicyCommandRules{
						Allow: []string{"*"},
					},
					Logs: k8sclient.PolicyLogRules{
						AllowPaths:        []string{"/**"},
						AllowJournalUnits: []string{"*"},
					},
					Limits: k8sclient.PolicyLimits{
						MaxExecSec:            300,
						MaxExecBytes:          104857600,
						MaxLogBytes:           104857600,
						MaxLogRateBytesPerSec: 10485760,
					},
				},
				{
					Name: "developer",
					Commands: k8sclient.PolicyCommandRules{
						Allow: []string{"ps"},
					},
					Logs: k8sclient.PolicyLogRules{
						AllowPaths:        []string{"/app/logs/**"},
						AllowJournalUnits: []string{"myapp.service"},
					},
					Limits: k8sclient.PolicyLimits{
						MaxExecSec:            60,
						MaxExecBytes:          10485760,
						MaxLogBytes:           10485760,
						MaxLogRateBytesPerSec: 1048576,
					},
				},
			},
			RoleBindings: []k8sclient.PolicyRoleBinding{
				{Role: "admin", Subjects: []k8sclient.PolicySubject{{Kind: "User", Name: "alice"}}},
			},
			DefaultRole: "developer",
		},
	}

	eval := createTestEvaluator(t, policy)

	t.Run("explicit binding overrides default", func(t *testing.T) {
		authz, err := eval.AuthorizeExec(context.Background(), &auth.Claims{Username: "alice"}, ExecRequest{
			MachineID: "test-machine",
			Command:   "tcpdump",
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if authz.Role != "admin" {
			t.Errorf("expected admin role from binding, got %q", authz.Role)
		}
	})

	t.Run("default role when no binding matches", func(t *testing.T) {
		authz, err := eval.AuthorizeExec(context.Background(), &auth.Claims{Username: "bob"}, ExecRequest{
			MachineID: "test-machine",
			Command:   "ps",
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if authz.Role != "developer" {
			t.Errorf("expected developer default role, got %q", authz.Role)
		}
	})

	t.Run("no role without default", func(t *testing.T) {
		noDefaultPolicy := &k8sclient.Policy{
			Name: "no-default-policy",
			Spec: k8sclient.PolicySpec{
				Revision: "v1.0.0",
				Roles:    policy.Spec.Roles,
				RoleBindings: []k8sclient.PolicyRoleBinding{
					{Role: "admin", Subjects: []k8sclient.PolicySubject{{Kind: "User", Name: "alice"}}},
				},
			},
		}
		evalNoDefault := createTestEvaluator(t, noDefaultPolicy)

		_, err := evalNoDefault.AuthorizeExec(context.Background(), &auth.Claims{Username: "unknown"}, ExecRequest{
			MachineID: "test-machine",
			Command:   "ps",
		})
		if err == nil {
			t.Fatal("expected error when no role matches and no default")
		}
		if !strings.Contains(err.Error(), "no matching role") {
			t.Errorf("expected 'no matching role' error, got: %v", err)
		}
	})
}

// Helper functions

func createTestEvaluator(t *testing.T, policy *k8sclient.Policy) *Evaluator {
	t.Helper()

	machineClient := &fakeMachineClient{
		machines: map[string]*k8sclient.Machine{
			"test-machine": {
				Name: "test-machine",
				Spec: k8sclient.MachineSpec{PolicyRef: policy.Name},
			},
		},
	}
	policyClient := &fakePolicyClient{
		policies: map[string]*k8sclient.Policy{
			policy.Name: policy,
		},
	}

	eval, err := New(Config{
		MachineClient: machineClient,
		PolicyClient:  policyClient,
	})
	if err != nil {
		t.Fatalf("failed to create evaluator: %v", err)
	}

	return eval
}

func findRole(roles []k8sclient.PolicyRole, name string) *k8sclient.PolicyRole {
	for i := range roles {
		if roles[i].Name == name {
			return &roles[i]
		}
	}
	return nil
}

