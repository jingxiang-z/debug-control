package cli

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAuditCommands(t *testing.T) {
	const id = "6cab67ab-916c-43f1-8047-d02cffe17063"
	const record = `{"id":"` + id + `","operationId":"op-1","machineId":"node","actor":"alice","action":"exec","command":"uptime","exitCode":0,"result":"ok"}`
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/audits":
			q := r.URL.Query()
			if q.Get("actor") != "alice" || q.Get("machineId") != "node" || q.Get("action") != "exec" || q.Get("pageSize") != "2" || q.Get("pageToken") != "x+/=" {
				t.Errorf("query: %v", q)
			}
			fmt.Fprintf(w, `{"items":[%s],"nextPageToken":"next"}`, record)
		case "/api/v1/audits/" + id:
			fmt.Fprint(w, record)
		default:
			t.Errorf("path %q", r.URL.Path)
		}
	}))
	defer ts.Close()
	t.Setenv("SRECTL_API_URL", ts.URL)
	t.Setenv("SRECTL_TOKEN", "demo")
	t.Setenv("SRECTL_OUTPUT", "table")
	code, out, stderr := invoke("get", "audits", "--actor", "alice", "--machine-id", "node", "--action", "exec", "--page-size", "2", "--page-token", "x+/=")
	if code != 0 || !strings.Contains(out, id) || !strings.Contains(stderr, "Next page token: next") {
		t.Fatalf("list: %d %q %q", code, out, stderr)
	}
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"get", "audit", id}, "alice"},
		{[]string{"get", "audits", id, "-o", "json"}, `"exitCode": 0`},
		{[]string{"describe", "audit", id}, "uptime"},
		{[]string{"describe", "audits", id, "-o", "yaml"}, "operationId: op-1"},
	} {
		code, out, stderr = invoke(tc.args...)
		if code != 0 || !strings.Contains(out, tc.want) || stderr != "" {
			t.Fatalf("%v: %d %q %q", tc.args, code, out, stderr)
		}
	}
	for _, args := range [][]string{{"get", "audit", id, "--action", "exec"}, {"describe", "audit"}, {"audit", "list"}} {
		if code, _, _ := invoke(args...); code == 0 {
			t.Errorf("accepted %v", args)
		}
	}
}
