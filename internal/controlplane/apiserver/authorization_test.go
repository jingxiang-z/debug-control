package apiserver

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"

	rbac "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/util/yaml"

	"github.com/jingxiang-z/sreplane/internal/auth"
	"github.com/jingxiang-z/sreplane/internal/controlplane/dispatcher"
	apiv1 "github.com/jingxiang-z/sreplane/pkg/proto/api/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	authz "k8s.io/api/authorization/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type reviewerFunc func(authz.SubjectAccessReviewSpec) (authz.SubjectAccessReviewStatus, error)

func (f reviewerFunc) Create(_ context.Context, r *authz.SubjectAccessReview, _ metav1.CreateOptions) (*authz.SubjectAccessReview, error) {
	result, err := f(r.Spec)
	return &authz.SubjectAccessReview{Status: result}, err
}

func TestInventoryAuthorization(t *testing.T) {
	ctx := auth.WithClaims(t.Context(), &auth.Claims{Username: "alice", UID: "id", Groups: []string{"ops"}})
	s := New(Config{Reviewer: reviewerFunc(func(spec authz.SubjectAccessReviewSpec) (authz.SubjectAccessReviewStatus, error) {
		a := spec.ResourceAttributes
		if spec.User != "alice" || spec.UID != "id" || len(spec.Groups) != 1 || spec.Groups[0] != "ops" || a.Group != "access.sreplane.io" || a.Resource != "inventory" || a.Verb != "get" || a.Name != "node" || a.Namespace != "" {
			t.Fatalf("unexpected review: %+v", spec)
		}
		return authz.SubjectAccessReviewStatus{}, nil
	})})
	if _, err := s.ListMachines(t.Context(), nil); status.Code(err) != codes.Unauthenticated {
		t.Fatal(err)
	}
	if _, err := s.GetMachine(ctx, &apiv1.GetMachineReq{Name: "node"}); status.Code(err) != codes.PermissionDenied {
		t.Fatal(err)
	}
}

func TestAuditReviewFailure(t *testing.T) {
	ctx := auth.WithClaims(t.Context(), &auth.Claims{Username: "alice"})
	for _, tc := range []struct {
		name   string
		result authz.SubjectAccessReviewStatus
		err    error
	}{
		{"review error", authz.SubjectAccessReviewStatus{}, errors.New("offline")},
		{"evaluation error", authz.SubjectAccessReviewStatus{Allowed: true, EvaluationError: "failed"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := New(Config{Reviewer: reviewerFunc(func(authz.SubjectAccessReviewSpec) (authz.SubjectAccessReviewStatus, error) { return tc.result, tc.err })})
			if _, err := s.ListAudits(ctx, &apiv1.ListAuditsReq{}); status.Code(err) != codes.Unavailable {
				t.Fatal(err)
			}
		})
	}
}

// Exercise the shipped ClusterRoles against the same checks the RPCs use.
func TestV1Roles(t *testing.T) {
	for _, tc := range []struct {
		role          string
		audits, admin bool
	}{{"viewer", false, false}, {"operator", true, false}, {"admin", true, true}} {
		t.Run(tc.role, func(t *testing.T) {
			raw, err := os.ReadFile("../../../charts/sreplane/files/rbac/" + tc.role + ".yaml")
			if err != nil {
				t.Fatal(err)
			}
			var role rbac.ClusterRole
			if err := yaml.UnmarshalStrict(raw, &role); err != nil {
				t.Fatal(err)
			}
			if role.Name != "sre-"+tc.role || role.Kind != "ClusterRole" || role.AggregationRule != nil {
				t.Fatal("unexpected role metadata")
			}
			expected := []string{"get inventory", "list inventory"}
			if tc.audits {
				expected = append(expected, "get audits", "list audits")
			}
			if tc.admin {
				expected = append(expected, "create cancellations", "create exec", "get logs", "watch logs")
			}
			var grants []string
			for _, r := range role.Rules {
				if !slices.Equal(r.APIGroups, []string{"access.sreplane.io"}) || len(r.NonResourceURLs)+len(r.ResourceNames) != 0 {
					t.Fatalf("unexpected rule %+v", r)
				}
				for _, v := range r.Verbs {
					for _, res := range r.Resources {
						grants = append(grants, v+" "+res)
					}
				}
			}
			slices.Sort(grants)
			slices.Sort(expected)
			if !slices.Equal(grants, expected) {
				t.Fatalf("grants %v, want %v", grants, expected)
			}
			ctx := auth.WithClaims(t.Context(), &auth.Claims{Username: "alice", UID: "id"})
			var checked string
			reviewer := reviewerFunc(func(spec authz.SubjectAccessReviewSpec) (authz.SubjectAccessReviewStatus, error) {
				a := spec.ResourceAttributes
				checked = a.Verb + " " + a.Resource
				return authz.SubjectAccessReviewStatus{Allowed: a.Group == "access.sreplane.io" && slices.Contains(grants, checked)}, nil
			})
			s := New(Config{Reviewer: reviewer, Dispatcher: dispatcher.New(dispatcher.Config{})})
			// Authorized queries reach the unconfigured store, even for another actor.
			want := codes.PermissionDenied
			if tc.audits {
				want = codes.FailedPrecondition
			}
			if _, err := s.ListAudits(ctx, &apiv1.ListAuditsReq{Actor: "bob"}); checked != "list audits" || status.Code(err) != want {
				t.Fatalf("audit review %q: %v", checked, err)
			}
			if _, err := s.Cancel(ctx, &apiv1.CancelReq{RequestId: "unknown"}); checked != "create cancellations" || (err == nil) != tc.admin {
				t.Fatalf("cancel review %q: %v", checked, err)
			}
			for _, check := range []struct {
				permission string
				call       func(*Server) error
			}{
				{"create exec", func(s *Server) error { return s.authorizeExec(ctx) }},
				{"get logs", func(s *Server) error { return s.authorizeLogs(ctx, false) }},
				{"watch logs", func(s *Server) error { return s.authorizeLogs(ctx, true) }},
			} {
				if err := check.call(s); checked != check.permission || (err == nil) != tc.admin {
					t.Fatalf("expected %s, checked %s: %v", check.permission, checked, err)
				}
			}
		})
	}
}
