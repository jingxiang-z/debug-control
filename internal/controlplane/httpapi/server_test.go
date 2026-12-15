package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	srev1 "github.com/jingxiang-z/sreplane/api/v1"
	"github.com/jingxiang-z/sreplane/internal/auth"
	"github.com/jingxiang-z/sreplane/internal/controlplane/k8sclient"
	api "github.com/jingxiang-z/sreplane/internal/openapi/v1"
	authn "k8s.io/api/authentication/v1"
	authz "k8s.io/api/authorization/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

type tokens struct{}

func (tokens) Create(_ context.Context, r *authn.TokenReview, _ metav1.CreateOptions) (*authn.TokenReview, error) {
	if r.Spec.Token == "offline" {
		return nil, errors.New("private details")
	}
	return &authn.TokenReview{Status: authn.TokenReviewStatus{
		Authenticated: r.Spec.Token == "valid",
		User:          authn.UserInfo{Username: "alice", UID: "uid", Groups: []string{"team"}},
	}}, nil
}

type reviewFunc func(authz.SubjectAccessReviewSpec) authz.SubjectAccessReviewStatus

func (f reviewFunc) Create(_ context.Context, r *authz.SubjectAccessReview, _ metav1.CreateOptions) (*authz.SubjectAccessReview, error) {
	return &authz.SubjectAccessReview{Status: f(r.Spec)}, nil
}

type machines struct {
	k8sclient.MachineClient
	list func(metav1.ListOptions) (*srev1.MachineList, error)
	get  func(string) (*srev1.Machine, error)
}

func (m machines) List(_ context.Context, o metav1.ListOptions) (*srev1.MachineList, error) {
	return m.list(o)
}
func (m machines) Get(_ context.Context, id string) (*srev1.Machine, error) { return m.get(id) }

func handler(t *testing.T, review reviewFunc, client machines) http.Handler {
	t.Helper()
	a, err := auth.NewTokenReviewAuthenticator(auth.TokenReviewConfig{Client: tokens{}})
	if err != nil {
		t.Fatal(err)
	}
	return New(Config{Authenticator: a, Reviewer: review, MachineClient: client})
}

const id = "0123456789abcdef0123456789abcdef"

func TestGeneratedClientInventory(t *testing.T) {
	seen := metav1.NewTime(time.Unix(123, 0).UTC())
	m := srev1.Machine{
		ObjectMeta: metav1.ObjectMeta{Name: id, Labels: map[string]string{"env": "Prod"}},
		Spec:       srev1.MachineSpec{BootstrapTokenRef: "private"},
		Status:     srev1.MachineStatus{Phase: "Healthy", Uptime: 42, AgentVersion: "dev", LastHeartbeat: &seen},
	}
	client := machines{
		list: func(o metav1.ListOptions) (*srev1.MachineList, error) {
			if o.LabelSelector != "env=Prod" || o.Limit != 1000 || o.Continue != "a+/=" {
				t.Errorf("list options: %+v", o)
			}
			return &srev1.MachineList{Items: []srev1.Machine{m, {ObjectMeta: metav1.ObjectMeta{Name: "other"}}}, ListMeta: metav1.ListMeta{Continue: "next"}}, nil
		},
		get: func(name string) (*srev1.Machine, error) {
			if name != id {
				t.Errorf("name %q", name)
			}
			return &m, nil
		},
	}
	review := func(spec authz.SubjectAccessReviewSpec) authz.SubjectAccessReviewStatus {
		a := spec.ResourceAttributes
		if spec.User != "alice" || spec.UID != "uid" || len(spec.Groups) != 1 || spec.Groups[0] != "team" ||
			a.Group != "access.sreplane.io" || a.Version != "v1" || a.Resource != "inventory" || a.Namespace != "" ||
			!((a.Verb == "get" && a.Name == id) || (a.Verb == "list" && a.Name == "")) {
			t.Errorf("bad review: %+v %+v", spec, a)
		}
		return authz.SubjectAccessReviewStatus{Allowed: true}
	}
	ts := httptest.NewServer(handler(t, review, client))
	defer ts.Close()
	c, err := api.NewClientWithResponses(ts.URL, api.WithRequestEditorFn(func(_ context.Context, r *http.Request) error {
		r.Header.Set("Authorization", "Bearer valid")
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	q, selector, token, size := "PROD", "env=Prod", "a+/=", 2000
	list, err := c.ListMachinesWithResponse(t.Context(), &api.ListMachinesParams{Q: &q, LabelSelector: &selector, PageToken: &token, PageSize: &size})
	if err != nil {
		t.Fatal(err)
	}
	page := list.JSON200
	if page == nil || len(page.Items) != 1 || page.Items[0].Id != id || page.NextPageToken != "next" {
		t.Fatalf("list: %s", list.Body)
	}
	get, err := c.GetMachineWithResponse(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	got := get.JSON200
	if got == nil || got.Id != id || got.Status != "Healthy" || got.Labels["env"] != "Prod" || got.AgentVersion != "dev" || got.UptimeSeconds != 42 || got.LastSeen == nil || !got.LastSeen.Equal(seen.Time) || strings.Contains(string(get.Body), "private") {
		t.Fatalf("get: %s", get.Body)
	}
}

func TestInventoryErrors(t *testing.T) {
	const path = "/api/v1/machines"
	for _, tc := range []struct {
		name, header, suffix string
		status               int
		reviews, reads       int
	}{
		{"missing", "", "", 401, 0, 0},
		{"wrong scheme", "Basic x", "/" + id, 401, 0, 0},
		{"invalid", "Bearer invalid", "", 401, 0, 0},
		{"token review unavailable", "Bearer offline", "", 503, 0, 0},
		{"denied", "Bearer valid", "/" + id, 403, 1, 0},
		{"inconclusive", "Bearer valid", "", 403, 1, 0},
		{"review failure", "Bearer valid", "", 503, 1, 0},
		{"invalid ID", "Bearer valid", "/..", 400, 1, 0},
		{"negative size", "Bearer valid", "?pageSize=-1", 400, 1, 0},
		{"invalid selector", "Bearer valid", "?labelSelector=%3D", 400, 1, 0},
		{"not found", "Bearer valid", "/" + id, 404, 1, 1},
		{"inventory unavailable", "Bearer valid", "", 503, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reviews, reads := 0, 0
			review := func(authz.SubjectAccessReviewSpec) authz.SubjectAccessReviewStatus {
				reviews++
				switch tc.name {
				case "denied":
					return authz.SubjectAccessReviewStatus{Allowed: true, Denied: true}
				case "inconclusive":
					return authz.SubjectAccessReviewStatus{}
				case "review failure":
					return authz.SubjectAccessReviewStatus{Allowed: true, EvaluationError: "private"}
				}
				return authz.SubjectAccessReviewStatus{Allowed: true}
			}
			client := machines{
				list: func(metav1.ListOptions) (*srev1.MachineList, error) { reads++; return nil, errors.New("private") },
				get: func(string) (*srev1.Machine, error) {
					reads++
					return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "machines"}, id)
				},
			}
			req := httptest.NewRequest(http.MethodGet, path+tc.suffix, nil)
			if tc.header != "" {
				req.Header.Set("Authorization", tc.header)
			}
			w := httptest.NewRecorder()
			handler(t, review, client).ServeHTTP(w, req)
			var body api.ErrorResponse
			if w.Code != tc.status || json.Unmarshal(w.Body.Bytes(), &body) != nil || body.Code == "" || body.Message == "" || strings.Contains(w.Body.String(), "private") || reads != tc.reads || reviews != tc.reviews {
				t.Fatalf("status %d, body %s, reviews %d, reads %d", w.Code, w.Body, reviews, reads)
			}
		})
	}
}

func TestEmptyFilteredPage(t *testing.T) {
	client := machines{list: func(o metav1.ListOptions) (*srev1.MachineList, error) {
		if o.Limit != 50 {
			t.Errorf("limit: %d", o.Limit)
		}
		return &srev1.MachineList{ListMeta: metav1.ListMeta{Continue: "next"}, Items: []srev1.Machine{{ObjectMeta: metav1.ObjectMeta{Name: id}}}}, nil
	}}
	r := handler(t, func(authz.SubjectAccessReviewSpec) authz.SubjectAccessReviewStatus {
		return authz.SubjectAccessReviewStatus{Allowed: true}
	}, client)
	req := httptest.NewRequest(http.MethodGet, "/api/v1/machines?q=missing", nil)
	req.Header.Set("Authorization", "Bearer valid")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	var page api.MachinePage
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &page) != nil || page.Items == nil || len(page.Items) != 0 || page.NextPageToken != "next" {
		t.Fatal(w.Body)
	}
}
