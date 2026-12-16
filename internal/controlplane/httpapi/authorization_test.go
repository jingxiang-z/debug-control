package httpapi

import (
	"context"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/jingxiang-z/sreplane/internal/auth"
	"github.com/jingxiang-z/sreplane/internal/controlplane/auditlog"
	authz "k8s.io/api/authorization/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
)

// Exercise the shipped ClusterRoles against every REST permission.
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
			authenticator, err := auth.NewTokenReviewAuthenticator(auth.TokenReviewConfig{Client: tokens{}})
			if err != nil {
				t.Fatal(err)
			}
			var checked string
			review := reviewFunc(func(spec authz.SubjectAccessReviewSpec) authz.SubjectAccessReviewStatus {
				a := spec.ResourceAttributes
				checked = a.Verb + " " + a.Resource
				return authz.SubjectAccessReviewStatus{Allowed: a.Group == "access.sreplane.io" && slices.Contains(grants, checked)}
			})
			// Allowed requests reach a missing dependency (503). Denied ones must stop at the review.
			h := New(Config{Authenticator: authenticator, Reviewer: review})
			for _, op := range []struct{ permission, method, path, body string }{
				{"list inventory", "GET", "/machines", ""},
				{"get inventory", "GET", "/machines/node", ""},
				{"list audits", "GET", "/audits?actor=bob", ""},
				{"get audits", "GET", "/audits/" + auditID, ""},
				{"create exec", "POST", "/machines/node/exec", `{"command":"uptime"}`},
				{"get logs", "GET", "/machines/node/logs?unit=demo", ""},
				{"watch logs", "GET", "/machines/node/logs?unit=demo&follow=true", ""},
				{"create cancellations", "POST", "/operations/unknown/cancel", ""},
			} {
				checked = ""
				req := httptest.NewRequest(op.method, "/api/v1"+op.path, strings.NewReader(op.body))
				req.Header.Set("Authorization", "Bearer valid")
				req.Header.Set("Content-Type", "application/json")
				w := httptest.NewRecorder()
				h.ServeHTTP(w, req)
				want := 403
				if slices.Contains(expected, op.permission) {
					want = 503
				}
				if w.Code != want || checked != op.permission {
					t.Errorf("%s %s: got %d (%s), want %d (%s)", op.method, op.path, w.Code, checked, want, op.permission)
				}
			}
		})
	}
}

type unavailableReviewer struct{}

func (unavailableReviewer) Create(context.Context, *authz.SubjectAccessReview, metav1.CreateOptions) (*authz.SubjectAccessReview, error) {
	return nil, context.DeadlineExceeded
}

func TestAuditReviewFailure(t *testing.T) {
	client := &audits{list: func(auditlog.ListParams) ([]auditlog.AuditEntry, error) {
		t.Fatal("accessed the store after an inconclusive review")
		return nil, nil
	}}
	a, err := auth.NewTokenReviewAuthenticator(auth.TokenReviewConfig{Client: tokens{}})
	if err != nil {
		t.Fatal(err)
	}
	h := New(Config{Authenticator: a, Reviewer: unavailableReviewer{}, AuditStore: client})
	req := httptest.NewRequest("GET", "/api/v1/audits", nil)
	req.Header.Set("Authorization", "Bearer valid")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 503 {
		t.Fatalf("expected unavailable, got %d", w.Code)
	}
}
