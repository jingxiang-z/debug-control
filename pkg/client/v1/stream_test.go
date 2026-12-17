package v1

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestStreamFraming(t *testing.T) {
	const started = ": keepalive\r\n\r\nevent:started\r\ndata:{\r\ndata:\"id\":\"op\"}\r\n\r\n"
	for _, tc := range []struct {
		name, body  string
		interrupted bool
	}{
		{"early EOF", "", true},
		{"partial terminal", "event: completed\ndata: {\"reason\":\"eof\"}\n", true},
		{"duplicate start", started, false},
		{"invalid base64", "event: chunk\ndata: {\"seq\":0,\"data\":\"@\"}\n\n", false},
		{"empty completion", "event: completed\ndata: {}\n\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := newStream(&http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream; charset=utf-8"}}, Body: io.NopCloser(strings.NewReader(started + tc.body))}, false)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if e, err := s.Recv(); err != nil || e.OperationID != "op" {
				t.Fatal(e, err)
			}
			if _, err := s.Recv(); err == nil || errors.Is(err, io.ErrUnexpectedEOF) != tc.interrupted {
				t.Fatalf("unexpected error %v", err)
			}
		})
	}
}

func TestStreamDoesNotReplay(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/again" {
			t.Error("replayed request")
		}
		if r.Method == http.MethodPost {
			http.Redirect(w, r, "/again", 307)
			return
		}
		w.Header().Set("Content-Type", "application/json")
	}))
	defer ts.Close()
	c, err := NewClient(ts.URL, WithToken("demo"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Exec(t.Context(), "node", ExecOptions{Command: "demo"}); err == nil {
		t.Fatal("accepted redirect")
	}
	if _, err = c.Logs(t.Context(), "node", LogOptions{FilePath: "/demo"}); err == nil {
		t.Fatal("accepted JSON stream")
	}
}

func TestCompletionContract(t *testing.T) {
	for _, tc := range []struct {
		payload    string
		exec, logs bool
	}{
		{`{"reason":"exited","exitCode":7}`, true, false},
		{`{"reason":"exited"}`, false, false},
		{`{"reason":"exited","exitCode":-1}`, false, false},
		{`{"reason":"eof"}`, false, true},
		{`{"reason":"timeout"}`, true, true},
		{`{"reason":"canceled"}`, true, true},
		{`{"reason":"limit_exceeded"}`, true, true},
		{`{"reason":"unexpected"}`, false, false},
	} {
		for _, exec := range []bool{true, false} {
			s := Stream{exec: exec, started: true}
			_, err := s.decode("completed", []byte(tc.payload))
			want := tc.logs
			if exec {
				want = tc.exec
			}
			if (err == nil) != want {
				t.Errorf("exec=%t payload=%s: %v", exec, tc.payload, err)
			}
		}
	}
}
