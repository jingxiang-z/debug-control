package httpapi

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jingxiang-z/sreplane/internal/auth"
	"github.com/jingxiang-z/sreplane/internal/controlplane/agentserver"
	"github.com/jingxiang-z/sreplane/internal/controlplane/auditlog"
	"github.com/jingxiang-z/sreplane/internal/controlplane/dispatcher"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
	v1 "github.com/jingxiang-z/sreplane/pkg/client/v1"
	authz "k8s.io/api/authorization/v1"
)

type testSession struct {
	apiURL     string
	ctx        context.Context
	disconnect context.CancelFunc
	sent       chan *agentv1.LinkMsg
	exec       chan auditlog.ExecRecord
	logs       chan auditlog.LogRecord
	*dispatcher.Dispatcher
}

func (a *testSession) Session(machine string) (agentserver.Session, error) { return a, nil }
func (a *testSession) Context() context.Context                            { return a.ctx }
func (a *testSession) Send(_ context.Context, m *agentv1.LinkMsg) error    { a.sent <- m; return nil }
func (a *testSession) RecordExec(_ context.Context, r auditlog.ExecRecord) error {
	a.exec <- r
	return nil
}
func (a *testSession) RecordLog(_ context.Context, r auditlog.LogRecord) error {
	a.logs <- r
	return nil
}

func operations(t *testing.T, permission string) (*testSession, *v1.Client) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	a := &testSession{ctx: ctx, disconnect: cancel, sent: make(chan *agentv1.LinkMsg, 10), exec: make(chan auditlog.ExecRecord, 4), logs: make(chan auditlog.LogRecord, 4)}
	a.Dispatcher = dispatcher.New(dispatcher.Config{AgentSender: a, AuditSink: a})
	token, err := auth.NewTokenReviewAuthenticator(auth.TokenReviewConfig{Client: tokens{}})
	if err != nil {
		t.Fatal(err)
	}
	h := New(Config{Dispatcher: a.Dispatcher, Authenticator: token, Reviewer: reviewFunc(func(spec authz.SubjectAccessReviewSpec) authz.SubjectAccessReviewStatus {
		r := spec.ResourceAttributes
		grant := r.Verb + " " + r.Resource
		return authz.SubjectAccessReviewStatus{Allowed: spec.User == "alice" && (grant == permission || permission != "" && grant == "create cancellations")}
	})})
	ts := httptest.NewServer(h)
	a.apiURL = ts.URL
	t.Cleanup(func() { cancel(); ts.Close() })
	hc := ts.Client()
	hc.Timeout = 4 * time.Second
	c, err := v1.NewClient(ts.URL, v1.WithToken("valid"), v1.WithHTTPClient(hc))
	if err != nil {
		t.Fatal(err)
	}
	return a, c
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case x := <-ch:
		return x
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for agent or audit")
		panic("unreachable")
	}
}

func nextEvent(t *testing.T, s *v1.Stream) *v1.Event {
	t.Helper()
	e, err := s.Recv()
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func checkHTTP(t *testing.T, err error, want int) {
	t.Helper()
	var api *v1.APIError
	if !errors.As(err, &api) || api.StatusCode != want || api.Code == "http_error" {
		t.Fatalf("want HTTP %d, got %v", want, err)
	}
}

func TestExecStream(t *testing.T) {
	a, c := operations(t, "create exec")
	opts := v1.ExecOptions{Command: "echo", Args: []string{"a b"}, OperationID: "op-1", TimeoutSeconds: 9999}
	s, err := c.Exec(t.Context(), id, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	req := receive(t, a.sent).GetExecRequest()
	if req.MachineId != id || req.Actor != "alice" || req.Args[0] != "a b" || req.TimeoutSec != 3600 || req.MaxOutputBytes != 4<<20 {
		t.Fatal(req)
	}
	if start := nextEvent(t, s); start.OperationID != "op-1" {
		t.Fatal(start)
	}
	_, err = c.Exec(t.Context(), id, opts)
	checkHTTP(t, err, 409)
	// Read binary output before letting the agent finish.
	a.HandleExecChunk(id, &agentv1.ExecChunk{RequestId: "op-1", Seq: 3, Data: []byte{0, 255}, Stream: agentv1.ExecStream_STDERR})
	if ch := nextEvent(t, s); ch.Seq != 3 || ch.Stream != "stderr" || string(ch.Data) != "\x00\xff" {
		t.Fatal(ch)
	}
	a.HandleExecResult(id, &agentv1.ExecResult{RequestId: "op-1", Note: "exited", ExitCode: 7, BytesStderr: 2})
	r := nextEvent(t, s).Completed
	if r == nil || r.Reason != "exited" || *r.ExitCode != 7 || r.BytesStderr != 2 {
		t.Fatal(r)
	}
	if _, err = s.Recv(); err != io.EOF {
		t.Fatal(err)
	}
	if rec := receive(t, a.exec); rec.ExitCode != 7 || rec.Actor != "alice" {
		t.Fatal(rec)
	}
	_, err = c.Cancel(t.Context(), "op-1")
	checkHTTP(t, err, 404)
}

func TestFollowCancel(t *testing.T) {
	a, c := operations(t, "watch logs")
	since := time.Unix(1730000000, 0).UTC()
	s, err := c.Logs(t.Context(), id, v1.LogOptions{JournalUnit: "kubelet", Follow: true, Since: since, Tail: 10001})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	op := nextEvent(t, s).OperationID
	req := receive(t, a.sent).GetLogRequest()
	if req.RequestId != op || req.GetJournalUnit() != "kubelet" || req.SinceUnixMs != since.UnixMilli() || req.MaxDurationS != 60 || req.TailLines != 10000 || !req.Follow {
		t.Fatal(req)
	}
	accepted, err := c.Cancel(t.Context(), op)
	if err != nil || !accepted.Accepted || accepted.ID != op {
		t.Fatal(accepted, err)
	}
	if receive(t, a.sent).GetCancelRequest().RequestId != op {
		t.Fatal("wrong cancellation")
	}
	a.HandleLogResult(id, &agentv1.LogResult{RequestId: op, EndedReason: "canceled"})
	if r := nextEvent(t, s).Completed; r == nil || r.Reason != "canceled" {
		t.Fatal(r)
	}
	if rec := receive(t, a.logs); rec.OriginalActor != "alice" || rec.CancellationActor != "alice" {
		t.Fatal(rec)
	}
}

func TestDisconnectAndRejection(t *testing.T) {
	a, c := operations(t, "get logs")
	for _, how := range []string{"close", "reject", "disconnect"} {
		s, err := c.Logs(t.Context(), id, v1.LogOptions{FilePath: "/a b"})
		if err != nil {
			t.Fatal(err)
		}
		op := nextEvent(t, s).OperationID
		if req := receive(t, a.sent).GetLogRequest(); req.GetFilePath() != "/a b" {
			t.Fatal(req)
		}
		switch how {
		case "close":
			s.Close()
			if receive(t, a.sent).GetCancelRequest().RequestId != op {
				t.Fatal("missing cancel")
			}
			a.HandleLogResult(id, &agentv1.LogResult{RequestId: op, EndedReason: "canceled"})
			if rec := receive(t, a.logs); rec.RequestID != op {
				t.Fatal(rec)
			}
			continue
		case "reject":
			a.HandleAgentAck(id, &agentv1.Ack{RequestId: op, Ok: false})
		case "disconnect":
			a.disconnect()
		}
		var problem *v1.StreamError
		if _, err := s.Recv(); !errors.As(err, &problem) {
			t.Fatalf("%s: %v", how, err)
		}
	}
}

func TestExecSurvivesDisconnect(t *testing.T) {
	a, c := operations(t, "create exec")
	s, err := c.Exec(t.Context(), id, v1.ExecOptions{Command: "uptime"})
	if err != nil {
		t.Fatal(err)
	}
	op := nextEvent(t, s).OperationID
	receive(t, a.sent)
	s.Close()
	a.HandleExecResult(id, &agentv1.ExecResult{RequestId: op, Note: "exited"})
	if rec := receive(t, a.exec); rec.RequestID != op || rec.Result != "exited" || len(a.sent) != 0 {
		t.Fatal(rec)
	}
}

func TestDeniedOperations(t *testing.T) {
	a, c := operations(t, "")
	_, err := c.Exec(t.Context(), id, v1.ExecOptions{Command: "uptime"})
	checkHTTP(t, err, 403)
	if rec := receive(t, a.exec); rec.Actor != "alice" || rec.Result != "denied" {
		t.Fatal(rec)
	}
	_, err = c.Logs(t.Context(), id, v1.LogOptions{FilePath: "/demo"})
	checkHTTP(t, err, 403)
	if rec := receive(t, a.logs); rec.Source != "file:/demo" || rec.Result != "denied" {
		t.Fatal(rec)
	}
	_, err = c.Cancel(t.Context(), "unknown")
	checkHTTP(t, err, 403)
	if len(a.sent) > 0 {
		t.Fatal("dispatched denied request")
	}
}

func TestEmptyLogCompletion(t *testing.T) {
	a, c := operations(t, "get logs")
	s, err := c.Logs(t.Context(), id, v1.LogOptions{FilePath: "/demo"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	op := nextEvent(t, s).OperationID
	a.HandleLogResult(id, &agentv1.LogResult{RequestId: op, EndedReason: "eof"})
	if r := nextEvent(t, s).Completed; r == nil || r.Reason != "eof" || r.BytesSent != 0 {
		t.Fatal(r)
	}
}

func TestInvalidOperations(t *testing.T) {
	a, _ := operations(t, "create exec")
	for _, body := range []string{`{"command":"  "}`, `{"command":"uptime","operationId":"a/b"}`, `{"command":"uptime","operationId":".."}`} {
		req, err := http.NewRequestWithContext(t.Context(), "POST", a.apiURL+"/api/v1/machines/"+id+"/exec", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer valid")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 400 {
			t.Errorf("body %s returned %d", body, resp.StatusCode)
		}
	}
	if len(a.sent) > 0 {
		t.Fatal("invalid operation reached agent")
	}
}

func TestDisconnectedAgentReturnsNotFound(t *testing.T) {
	agents := agentserver.New(agentserver.Config{})
	defer agents.Shutdown()
	a, err := auth.NewTokenReviewAuthenticator(auth.TokenReviewConfig{Client: tokens{}})
	if err != nil {
		t.Fatal(err)
	}
	h := New(Config{
		Authenticator: a,
		Reviewer: reviewFunc(func(authz.SubjectAccessReviewSpec) authz.SubjectAccessReviewStatus {
			return authz.SubjectAccessReviewStatus{Allowed: true}
		}),
		Dispatcher: dispatcher.New(dispatcher.Config{AgentSender: agents}),
	})
	ts := httptest.NewServer(h)
	defer ts.Close()
	c, err := v1.NewClient(ts.URL, v1.WithToken("valid"))
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Logs(t.Context(), id, v1.LogOptions{JournalUnit: "demo"})
	checkHTTP(t, err, 404)
}

func TestFileLogsRejectSince(t *testing.T) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/api/v1/machines/node/logs?file=x&since=1970-01-01T00:00:00Z", nil)
	server{}.getLogs(c)
	if w.Code != 400 {
		t.Fatalf("expected 400, got %d", w.Code)
	}
}
