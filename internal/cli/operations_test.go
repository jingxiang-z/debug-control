package cli

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	v1 "github.com/jingxiang-z/sreplane/pkg/client/v1"
)

func TestOperationCommands(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer demo" {
			t.Error("missing bearer token")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		switch r.Method + " " + r.URL.Path {
		case "POST /api/v1/machines/node/exec":
			var req v1.ExecOptions
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Command != "demo" || !slices.Equal(req.Args, []string{"--flag", "a b", "--"}) || req.TimeoutSeconds != 2 || req.OperationID != "op" {
				t.Errorf("exec: %+v %v", req, err)
			}
			fmt.Fprint(w, "event: started\ndata: {\"id\":\"op\"}\n\n"+
				"event: chunk\ndata: {\"stream\":\"stdout\",\"seq\":0,\"data\":\"AP8=\"}\n\n"+
				"event: chunk\ndata: {\"stream\":\"stderr\",\"seq\":0,\"data\":\"ZXJy\"}\n\n"+
				"event: completed\ndata: {\"reason\":\"exited\",\"exitCode\":17}\n\n")
		case "GET /api/v1/machines/node/logs":
			q := r.URL.Query()
			if q.Get("maxDurationSeconds") != "60" || q.Get("unit") != "kubelet" || q.Get("follow") != "true" || q.Get("tail") != "5" || q.Get("since") != "2026-01-01T00:00:00Z" {
				t.Errorf("logs: %v", q)
			}
			fmt.Fprint(w, "event: started\ndata: {\"id\":\"op\"}\n\nevent: chunk\ndata: {\"seq\":0,\"data\":\"b2sK\"}\n\nevent: completed\ndata: {\"reason\":\"eof\"}\n\n")
		case "POST /api/v1/operations/op/cancel":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(202)
			fmt.Fprint(w, `{"id":"op","accepted":true}`)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
	}))
	defer ts.Close()
	t.Setenv("SRECTL_API_URL", ts.URL)
	t.Setenv("SRECTL_TOKEN", "demo")
	code, out, stderr := invoke("exec", "node", "--operation-id", "op", "--timeout", "2s", "--", "demo", "--flag", "a b", "--")
	if code != 17 || out != "\x00\xff" || !strings.HasSuffix(stderr, "err") {
		t.Fatalf("exec %d %q %q", code, out, stderr)
	}
	code, out, stderr = invoke("logs", "node", "--unit", "kubelet", "-f", "--tail", "5", "--since", "2026-01-01T00:00:00Z")
	if code != 0 || out != "ok\n" {
		t.Fatalf("logs %d %q %q", code, out, stderr)
	}
	code, out, stderr = invoke("cancel", "op", "-o", "json")
	if code != 0 || !strings.Contains(out, `"accepted": true`) {
		t.Fatalf("cancel %d %q %q", code, out, stderr)
	}
	for _, args := range [][]string{{"exec", "node", "demo"}, {"logs", "node"}, {"logs", "node", "--file", "x", "--since", "10m"}, {"logs", "node", "--file", "x", "--unit", "y"}, {"cancel"}} {
		if code, _, _ := invoke(args...); code == 0 {
			t.Errorf("accepted %v", args)
		}
	}
}
