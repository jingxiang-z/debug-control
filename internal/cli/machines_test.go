package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

func invoke(args ...string) (int, string, string) {
	var out, errOut bytes.Buffer
	code := Run(args, strings.NewReader(""), &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestInventoryCommands(t *testing.T) {
	const m = `{"id":"abc","status":"Healthy","labels":{"zone":"east","env":"prod"},"uptimeSeconds":65,"agentVersion":"dev"}`
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("Authorization") != "Bearer demo" {
			w.WriteHeader(401)
			fmt.Fprint(w, `{"code":"unauthenticated","message":"invalid bearer token"}`)
			return
		}
		switch r.URL.Path {
		case "/api/v1/machines":
			if q := r.URL.Query(); len(q) > 0 && (q.Get("labelSelector") != "env=prod" || q.Get("pageToken") != "x+/=" || q.Get("pageSize") != "2" || q.Get("q") != "east") {
				t.Errorf("invalid query: %v", q)
			}
			fmt.Fprintf(w, `{"items":[%s],"nextPageToken":"next"}`, m)
		case "/api/v1/machines/abc":
			fmt.Fprint(w, m)
		default:
			t.Errorf("unexpected URL: %v", r.URL)
		}
	}))
	defer ts.Close()
	t.Setenv("SRECTL_SERVER", "invalid-grpc-address")
	t.Setenv("SRECTL_API_URL", ts.URL)
	t.Setenv("SRECTL_TOKEN", "demo")
	t.Setenv("SRECTL_OUTPUT", "table")
	code, out, stderr := invoke("get", "machines", "-l", "env=prod", "--query", "east", "--page-size", "2", "--page-token", "x+/=")
	if code != 0 || !strings.Contains(out, "Healthy") || !strings.Contains(out, "1m") || !strings.Contains(stderr, "Next page token: next") {
		t.Fatalf("list: %d %q %q", code, out, stderr)
	}
	code, out, stderr = invoke("get", "machine", "abc", "-o", "yaml")
	var got map[string]any
	if code != 0 || stderr != "" || yaml.Unmarshal([]byte(out), &got) != nil || got["id"] != "abc" || !strings.Contains(out, "id: abc") {
		t.Fatalf("YAML: %d %q %q", code, out, stderr)
	}
	code, out, stderr = invoke("get", "machines", "-o", "json")
	if code != 0 || stderr != "" || !json.Valid([]byte(out)) || !strings.Contains(out, `"nextPageToken": "next"`) {
		t.Fatalf("JSON: %d %q %q", code, out, stderr)
	}
	code, out, stderr = invoke("describe", "machine", "abc")
	if code != 0 || stderr != "" || !strings.Contains(out, "Agent Version: dev") || !strings.Contains(out, "env=prod, zone=east") {
		t.Fatalf("describe: %d %q %q", code, out, stderr)
	}
	code, out, stderr = invoke("get", "machine", "abc", "--token", "wrong")
	if code != 1 || out != "" || !strings.Contains(stderr, "invalid bearer token") {
		t.Fatalf("error: %d %q %q", code, out, stderr)
	}
	t.Setenv("SRECTL_TOKEN", "")
	t.Setenv("SRECTL_API_URL", "invalid")
	path := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(path, []byte(`apiVersion: v1
kind: Config
current-context: demo
contexts:
- name: demo
  context: {cluster: demo, user: alice}
clusters:
- name: demo
  cluster: {server: "https://example.com"}
users:
- name: alice
  user: {token: demo}
`), 0600); err != nil {
		t.Fatal(err)
	}
	code, out, stderr = invoke("--api-url", ts.URL, "--kubeconfig", path, "get", "machines", "abc")
	if code != 0 || !strings.Contains(out, "abc") || stderr != "" {
		t.Fatalf("kubeconfig: %d %q %q", code, out, stderr)
	}
}

func TestFlagsAndHelp(t *testing.T) {
	t.Setenv("SRECTL_TOKEN", "private-token")
	for _, cmd := range []string{"get", "describe", "audit", "logs", "exec", "cancel"} {
		code, out, stderr := invoke(cmd, "--help")
		if code != 0 || !strings.Contains(out, "Usage:") || strings.Contains(out+stderr, "private-token") {
			t.Errorf("invalid help for %s", cmd)
		}
	}
	for _, args := range [][]string{{"describe", "machine"}, {"get", "machines", "-o", "bogus"}, {"get", "machine", "abc", "-l", "env=prod"}, {"get", "machines", "--request-timeout=0"}} {
		if code, _, stderr := invoke(args...); code != 1 || stderr == "" {
			t.Errorf("expected validation error for %v", args)
		}
	}
}
