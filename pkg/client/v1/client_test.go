package v1_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	v1 "github.com/jingxiang-z/sreplane/pkg/client/v1"
)

func TestInventory(t *testing.T) {
	const machine = `{"id":"abc","labels":{"env":"prod"},"status":"Healthy","uptimeSeconds":92,"agentVersion":"dev","lastSeen":"2026-01-01T00:00:00Z"}`
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			t.Errorf("unexpected method %s", r.Method)
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/machines":
			q := r.URL.Query()
			if q.Get("pageToken") != "x+/=" || q.Get("labelSelector") != "env=prod,app=gpu" || q.Get("q") != "a & b" || q.Get("pageSize") != "10" || r.Header.Get("Authorization") != "Bearer token-1" {
				t.Errorf("invalid list request: %v", r.URL)
			}
			fmt.Fprintf(w, `{"items":[%s],"nextPageToken":"next"}`, machine)
		case "/api/v1/machines/abc":
			if r.Header.Get("Authorization") != "Bearer token-2" {
				t.Error("stale credential")
			}
			fmt.Fprint(w, machine)
		default:
			t.Errorf("unexpected path %v", r.URL)
		}
	}))
	defer ts.Close()
	calls := 0
	client, err := v1.NewClient(ts.URL+"/", v1.WithHTTPClient(ts.Client()), v1.WithTokenProvider(func(context.Context) (string, error) {
		calls++
		return fmt.Sprintf("token-%d", calls), nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	page, err := client.ListMachines(t.Context(), v1.ListMachinesOptions{Query: "a & b", PageToken: "x+/=", LabelSelector: "env=prod,app=gpu", PageSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	if page.NextPageToken != "next" || len(page.Items) != 1 || page.Items[0].ID != "abc" {
		t.Fatalf("bad page: %+v", page)
	}
	m, err := client.GetMachine(t.Context(), page.Items[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if m.ID != "abc" || m.Labels["env"] != "prod" || m.Status != "Healthy" || m.UptimeSeconds != 92 || m.LastSeen == nil || m.AgentVersion != "dev" {
		t.Fatalf("bad machine: %+v", m)
	}
}

func TestErrors(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer demo" {
			t.Error("expected bearer token")
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprint(w, `{"code":"forbidden","message":"access denied"}`)
	}))
	defer ts.Close()
	c, err := v1.NewClient(ts.URL, v1.WithToken("demo"))
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.ListMachines(t.Context(), v1.ListMachinesOptions{})
	var apiErr *v1.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != 403 || apiErr.Code != "forbidden" || apiErr.Message != "access denied" {
		t.Fatalf("error: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.GetMachine(ctx, "abc"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
}

func TestInvalidArguments(t *testing.T) {
	for _, origin := range []string{"", "grpc://localhost:8443", "http://localhost/api/v1", "https://user@example.com", "https://host?q=x"} {
		if _, err := v1.NewClient(origin, v1.WithToken("demo")); err == nil {
			t.Errorf("accepted %q", origin)
		}
	}
	tokenErr := errors.New("missing credentials")
	c, err := v1.NewClient("https://example.com", v1.WithTokenProvider(func(context.Context) (string, error) { return "", tokenErr }))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.GetMachine(t.Context(), "abc"); !errors.Is(err, tokenErr) {
		t.Errorf("lost provider error: %v", err)
	}
	for _, id := range []string{"", "..", "id/other"} {
		if _, err = c.GetMachine(t.Context(), id); err == nil || errors.Is(err, tokenErr) {
			t.Errorf("accepted %q", id)
		}
	}
	for _, opts := range []v1.ExecOptions{{Command: " "}, {Command: "echo", OperationID: "a/b"}} {
		if _, err := c.Exec(t.Context(), "abc", opts); err == nil || errors.Is(err, tokenErr) {
			t.Errorf("accepted %+v", opts)
		}
	}
	if _, err := c.Logs(t.Context(), "abc", v1.LogOptions{FilePath: "x", OperationID: ".."}); err == nil || errors.Is(err, tokenErr) {
		t.Error("accepted invalid log operation ID")
	}
	if _, err := c.Cancel(t.Context(), "bad\nid"); err == nil || errors.Is(err, tokenErr) {
		t.Error("accepted invalid cancellation ID")
	}
	if _, err := c.Logs(t.Context(), "abc", v1.LogOptions{FilePath: "x", Since: time.Unix(0, 0)}); err == nil || errors.Is(err, tokenErr) {
		t.Error("accepted since with file")
	}
	if _, err := c.ListMachines(t.Context(), v1.ListMachinesOptions{PageSize: -1}); err == nil || errors.Is(err, tokenErr) {
		t.Error("accepted negative page size")
	}
}
