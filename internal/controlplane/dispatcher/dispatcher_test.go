package dispatcher

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jingxiang-z/sreplane/internal/controlplane/agentserver"
	"github.com/jingxiang-z/sreplane/internal/controlplane/auditlog"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

type fakeAgentSender struct {
	mu   sync.Mutex
	sent []*agentv1.LinkMsg
	err  error
}

func (f *fakeAgentSender) Session(machine string) (agentserver.Session, error) {
	return f, nil
}
func (f *fakeAgentSender) Context() context.Context { return context.Background() }
func (f *fakeAgentSender) Send(_ context.Context, msg *agentv1.LinkMsg) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}

	f.sent = append(f.sent, msg)
	return nil
}

func newTestDispatcher(sender AgentSender) *Dispatcher {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	d := New(Config{
		AgentSender: sender,
		Logger:      logger,
	})

	return d
}

func TestDispatcherExecHappyPath(t *testing.T) {
	sender := &fakeAgentSender{}
	d := newTestDispatcher(sender)

	req := &ExecRequest{
		MachineID: "machine-1",
		Command:   "echo",
		Args:      []string{"hello"},
	}

	handle, err := d.DispatchExec(context.Background(), req, DispatchMetadata{})
	if err != nil {
		t.Fatalf("DispatchExec failed: %v", err)
	}
	if len(sender.sent) != 1 {
		t.Fatalf("expected one message to be sent to agent, got %d", len(sender.sent))
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	eventCh := make(chan Event, 2)
	go func() {
		for {
			select {
			case ev, ok := <-handle.Events:
				if !ok {
					close(eventCh)
					return
				}
				eventCh <- ev
			case <-ctx.Done():
				return
			}
		}
	}()

	chunk := &agentv1.ExecChunk{
		RequestId: handle.RequestID,
		Stream:    agentv1.ExecStream_STDOUT,
		Seq:       1,
		Data:      []byte("test"),
	}
	d.HandleExecChunk("machine-1", chunk)

	select {
	case ev := <-eventCh:
		if ev.ExecChunk == nil || string(ev.ExecChunk.Data) != "test" {
			t.Fatalf("expected exec chunk event, got %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for exec chunk event")
	}

	outcome := &agentv1.ExecResult{
		RequestId: handle.RequestID,
		ExitCode:  0,
		Note:      "exited",
	}
	d.HandleExecResult("machine-1", outcome)

	select {
	case ev := <-eventCh:
		if ev.ExecResult == nil || ev.ExecResult.Note != "exited" {
			t.Fatalf("expected exec outcome event, got %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for exec outcome")
	}

	// Channel should close after outcome
	select {
	case _, ok := <-handle.Events:
		if ok {
			t.Fatal("expected events channel to be closed after outcome")
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for events channel to close")
	}
}

func TestDispatcherExecAckFailure(t *testing.T) {
	sender := &fakeAgentSender{}
	d := newTestDispatcher(sender)

	req := &ExecRequest{
		MachineID: "machine-1",
		Command:   "uname",
	}
	handle, err := d.DispatchExec(context.Background(), req, DispatchMetadata{})
	if err != nil {
		t.Fatalf("DispatchExec failed: %v", err)
	}

	d.HandleAgentAck("machine-1", &agentv1.Ack{
		RequestId: handle.RequestID,
		Ok:        false,
		Reason:    "denied",
	})

	select {
	case ev, ok := <-handle.Events:
		if !ok {
			t.Fatal("expected error event before channel close")
		}
		if ev.Err == nil {
			t.Fatal("expected error from failed ack")
		}
	default:
		t.Fatal("expected dispatcher to emit an error event")
	}
}

func TestDispatcherCancel(t *testing.T) {
	sender := &fakeAgentSender{}
	d := newTestDispatcher(sender)

	req := &LogRequest{
		MachineID: "machine-1",
		FilePath:  "/var/log/syslog",
	}
	handle, err := d.DispatchLogs(context.Background(), req, DispatchMetadata{})
	if err != nil {
		t.Fatalf("DispatchLogs failed: %v", err)
	}

	accepted, err := d.Cancel(handle.RequestID, "alice")
	if err != nil {
		t.Fatalf("Cancel returned error: %v", err)
	}
	if !accepted {
		t.Fatal("expected cancel to be accepted")
	}

	sender.mu.Lock()
	defer sender.mu.Unlock()
	if len(sender.sent) != 2 {
		t.Fatalf("expected two messages (log req + cancel), got %d", len(sender.sent))
	}
	if sender.sent[1].GetCancelRequest() == nil {
		t.Fatalf("expected second message to be cancel request")
	}
}

func TestDispatcherRecordsExecAudit(t *testing.T) {
	sender := &fakeAgentSender{}
	sink := newCapturingAuditSink()
	d := newTestDispatcher(sender)
	d.auditSink = sink

	req := &ExecRequest{
		MachineID: "machine-a",
		Command:   "uname",
		Args:      []string{"-a"},
	}

	handle, err := d.DispatchExec(context.Background(), req, DispatchMetadata{Actor: "  alice  "})
	if err != nil {
		t.Fatalf("DispatchExec failed: %v", err)
	}

	// The asynchronous agent sender and audit must use the same snapshot.
	req.Args[0] = "mutated"
	msg := sender.sent[0].GetExecRequest()
	if handle.RequestID == "" || msg.RequestId != handle.RequestID || msg.Actor != "alice" || len(msg.Args) != 1 || msg.Args[0] != "-a" {
		t.Fatalf("unexpected agent request: %v", msg)
	}

	d.HandleExecResult("machine-a", &agentv1.ExecResult{
		RequestId:    handle.RequestID,
		ExitCode:     0,
		BytesStdout:  128,
		BytesStderr:  2,
		StartUnixMs:  1_000,
		EndUnixMs:    2_000,
		Note:         "exited",
		ResolvedPath: "/usr/bin/uname",
	})

	select {
	case rec := <-sink.execCh:
		if rec.Actor != "alice" {
			t.Fatal("missing actor")
		}
		if rec.RequestID != handle.RequestID || len(rec.Args) != 1 || rec.Args[0] != "-a" {
			t.Fatalf("audit differs from dispatched request: %+v", rec)
		}
		if rec.Command != "uname" {
			t.Fatalf("expected command to be uname, got %s", rec.Command)
		}
		if rec.Machine != "machine-a" {
			t.Fatalf("expected machine-a, got %s", rec.Machine)
		}
		if rec.BytesTransferred != 130 {
			t.Fatalf("expected 130 bytes, got %d", rec.BytesTransferred)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for exec audit record")
	}
}

func TestDispatcherRecordsLogAudit(t *testing.T) {
	sender := &fakeAgentSender{}
	sink := newCapturingAuditSink()
	d := newTestDispatcher(sender)
	d.auditSink = sink

	req := &LogRequest{
		MachineID: "machine-b",
		FilePath:  "/var/log/syslog",
	}

	handle, err := d.DispatchLogs(context.Background(), req, DispatchMetadata{Actor: "alice"})
	if err != nil {
		t.Fatalf("DispatchLogs failed: %v", err)
	}

	d.HandleLogResult("machine-b", &agentv1.LogResult{
		RequestId:   handle.RequestID,
		BytesSent:   2048,
		EndedReason: "eof",
		StartUnixMs: 500,
		EndUnixMs:   1500,
	})

	select {
	case rec := <-sink.logCh:
		if rec.Actor != "alice" {
			t.Fatal("missing actor")
		}
		if rec.Source != "file:/var/log/syslog" {
			t.Fatalf("expected file source, got %s", rec.Source)
		}
		if rec.Result != "eof" {
			t.Fatalf("expected eof result, got %s", rec.Result)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for log audit record")
	}
}

type capturingAuditSink struct {
	execCh chan auditlog.ExecRecord
	logCh  chan auditlog.LogRecord
}

func newCapturingAuditSink() *capturingAuditSink {
	return &capturingAuditSink{
		execCh: make(chan auditlog.ExecRecord, 1),
		logCh:  make(chan auditlog.LogRecord, 1),
	}
}

func (c *capturingAuditSink) RecordExec(ctx context.Context, rec auditlog.ExecRecord) error {
	c.execCh <- rec
	return nil
}

func (c *capturingAuditSink) RecordLog(ctx context.Context, rec auditlog.LogRecord) error {
	c.logCh <- rec
	return nil
}

func TestDispatcherRejectsMismatchedResponses(t *testing.T) {
	const id = "req-1"
	sendExecChunk := func(d *Dispatcher, machine string) { d.HandleExecChunk(machine, &agentv1.ExecChunk{RequestId: id}) }
	sendExecResult := func(d *Dispatcher, machine string) {
		d.HandleExecResult(machine, &agentv1.ExecResult{RequestId: id})
	}
	sendLogChunk := func(d *Dispatcher, machine string) { d.HandleLogChunk(machine, &agentv1.LogChunk{RequestId: id}) }
	sendLogResult := func(d *Dispatcher, machine string) { d.HandleLogResult(machine, &agentv1.LogResult{RequestId: id}) }

	for _, tc := range []struct {
		name    string
		kind    requestKind
		machine string
		send    func(*Dispatcher, string)
	}{
		{"foreign exec chunk", requestKindExec, "other", sendExecChunk},
		{"foreign exec outcome", requestKindExec, "other", sendExecResult},
		{"foreign log chunk", requestKindLogs, "other", sendLogChunk},
		{"foreign log outcome", requestKindLogs, "other", sendLogResult},
		{"log chunk for exec", requestKindExec, "owner", sendLogChunk},
		{"log outcome for exec", requestKindExec, "owner", sendLogResult},
		{"exec chunk for logs", requestKindLogs, "owner", sendExecChunk},
		{"exec outcome for logs", requestKindLogs, "owner", sendExecResult},
		{"foreign nack", requestKindExec, "other", func(d *Dispatcher, machine string) {
			d.HandleAgentAck(machine, &agentv1.Ack{RequestId: id, Ok: false})
		}},
		{"foreign error", requestKindLogs, "other", func(d *Dispatcher, machine string) {
			d.HandleAgentCtrlError(machine, &agentv1.CtrlError{RequestId: id})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := newTestDispatcher(&fakeAgentSender{})
				sink := newCapturingAuditSink()
				d.auditSink = sink
				state, err := d.registerRequest(id, "owner", tc.kind, auditMetadata{})
				if err != nil {
					t.Fatal(err)
				}
				tc.send(d, tc.machine)
				synctest.Wait()
				if len(sink.execCh)+len(sink.logCh) != 0 {
					t.Error("unexpected audit write")
				}
				select {
				case <-state.events:
					t.Fatal("unexpected event or stream closure")
				default:
				}
				if tc.kind == requestKindExec {
					sendExecResult(d, "owner")
				} else {
					sendLogResult(d, "owner")
				}
				if len(state.events) != 1 || d.getRequest(id) != nil {
					t.Fatal("owner could not complete request")
				}
			})
		})
	}
}

func TestDispatcherLateCompletionCannotRetireReusedID(t *testing.T) {
	d := newTestDispatcher(&fakeAgentSender{})
	old, err := d.registerRequest("id", "first", requestKindExec, auditMetadata{})
	if err != nil {
		t.Fatal(err)
	}
	d.abort(old, context.Canceled)
	current, err := d.registerRequest("id", "second", requestKindLogs, auditMetadata{})
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a response validated just before the first request was aborted.
	d.deliverEvent(old, Event{ExecResult: &ExecResult{OperationID: "id"}})
	if d.getRequest("id") != current || len(current.events) != 0 {
		t.Fatal("late completion affected the new request")
	}
}

func TestAbortRequestWithFullBuffer(t *testing.T) {
	for _, tc := range []struct {
		name string
		send func(*Dispatcher)
	}{
		{"no pending sender", nil},
		{"blocked chunk", func(d *Dispatcher) {
			d.HandleLogChunk("owner", &agentv1.LogChunk{RequestId: "id"})
		}},
		{"blocked outcome", func(d *Dispatcher) {
			d.HandleLogResult("owner", &agentv1.LogResult{RequestId: "id"})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := newTestDispatcher(&fakeAgentSender{})
				state, err := d.registerRequest("id", "owner", requestKindLogs, auditMetadata{})
				if err != nil {
					t.Fatal(err)
				}
				for range cap(state.events) {
					d.HandleLogChunk("owner", &agentv1.LogChunk{RequestId: "id"})
				}
				var senderDone bool
				if tc.send != nil {
					go func() {
						tc.send(d)
						senderDone = true
					}()
					synctest.Wait()
					if !senderDone {
						t.Fatal("slow reader stalled the agent")
					}
				}
				go d.abort(state, context.Canceled)
				synctest.Wait()
				if d.getRequest("id") != nil {
					t.Error("abort blocked on a full buffer")
				}
				if tc.send != nil && !senderDone {
					t.Error("sender still blocked after abort")
				}
				// Drain only after checking that abort completed without a reader.
				n := 0
				for range state.events {
					n++
				}
				if n != cap(state.events) {
					t.Errorf("got %d events, want only the original buffer", n)
				}
			})
		})
	}
}

func TestConcurrentAbortRequest(t *testing.T) {
	d := newTestDispatcher(&fakeAgentSender{})
	state, err := d.registerRequest("id", "owner", requestKindExec, auditMetadata{})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { d.abort(state, context.Canceled) })
	}
	wg.Wait()
	if ev, ok := <-state.events; !ok || ev.Err != context.Canceled {
		t.Fatalf("expected cancellation, got %+v", ev)
	}
	if _, ok := <-state.events; ok {
		t.Fatal("expected channel closure after one cancellation")
	}
}

func TestDispatchLimits(t *testing.T) {
	for _, tc := range []struct {
		seconds     uint32
		bytes       uint64
		wantSeconds uint32
		wantBytes   uint64
	}{
		{0, 0, 60, 4 << 20}, {10, 512, 10, 512}, {601, 512, 601, 512}, {3601, 5 << 20, 3600, 4 << 20},
	} {
		sender := &fakeAgentSender{}
		d := newTestDispatcher(sender)
		_, err := d.DispatchExec(t.Context(), &ExecRequest{MachineID: "node", Command: "uname", TimeoutSec: tc.seconds, MaxOutputBytes: tc.bytes}, DispatchMetadata{})
		if err != nil {
			t.Fatal(err)
		}
		_, err = d.DispatchLogs(t.Context(), &LogRequest{MachineID: "node", JournalUnit: "test.service", TailLines: 10001, MaxDurationS: tc.seconds, MaxBytes: tc.bytes}, DispatchMetadata{})
		if err != nil {
			t.Fatal(err)
		}
		exec, logs := sender.sent[0].GetExecRequest(), sender.sent[1].GetLogRequest()
		if exec.TimeoutSec != tc.wantSeconds || exec.MaxOutputBytes != tc.wantBytes || logs.MaxDurationS != tc.wantSeconds || logs.MaxBytes != tc.wantBytes || logs.TailLines != 10000 || logs.MaxRateBytesPerSec != 1<<20 {
			t.Fatalf("unexpected dispatch limits: %v %v", exec, logs)
		}
	}
}

func TestDetachedCommandRetainsAuditUntilResult(t *testing.T) {
	sender := &fakeAgentSender{}
	d := newTestDispatcher(sender)
	sink := newCapturingAuditSink()
	d.auditSink = sink
	req := &ExecRequest{OperationID: "same", MachineID: "node", Command: "uptime"}
	h, err := d.DispatchExec(t.Context(), req, DispatchMetadata{Actor: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	d.Detach(h)
	if _, ok := <-h.Events; ok {
		t.Fatal("output channel still open")
	}
	for range 100 {
		d.HandleExecChunk("node", &agentv1.ExecChunk{RequestId: "same"})
	}
	if len(sender.sent) != 1 {
		t.Fatal("disconnect cancelled a command")
	}
	if _, err := d.DispatchExec(t.Context(), req, DispatchMetadata{}); err == nil {
		t.Fatal("reused active ID")
	}
	d.HandleExecResult("node", &agentv1.ExecResult{RequestId: "same", Note: "exited"})
	select {
	case r := <-sink.execCh:
		if r.Actor != "alice" || r.Command != "uptime" || r.Result != "exited" {
			t.Fatal(r)
		}
	case <-time.After(time.Second):
		t.Fatal("missing detached audit")
	}
	if d.getRequest("same") != nil {
		t.Fatal("request not retired")
	}
}

func TestAgentMissingResultExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDispatcher(&fakeAgentSender{})
		h, err := d.DispatchExec(t.Context(), &ExecRequest{MachineID: "node", Command: "uptime"}, DispatchMetadata{})
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if d.getRequest(h.RequestID) == nil {
			t.Fatal("retired before the agent could report its result")
		}
		time.Sleep(resultGracePeriod + time.Second)
		synctest.Wait()
		if ev := <-h.Events; ev.Err == nil || d.getRequest(h.RequestID) != nil {
			t.Fatalf("expected interrupted operation, got %+v", ev)
		}
	})
}

func TestStaleLogHandleCannotDetachReusedID(t *testing.T) {
	sender := &fakeAgentSender{}
	d := newTestDispatcher(sender)
	req := &LogRequest{MachineID: "node", OperationID: "same", FilePath: "/app.log"}
	old, err := d.DispatchLogs(t.Context(), req, DispatchMetadata{})
	if err != nil {
		t.Fatal(err)
	}
	d.HandleLogResult("node", &agentv1.LogResult{RequestId: req.OperationID, EndedReason: "eof"})
	current, err := d.DispatchLogs(t.Context(), req, DispatchMetadata{})
	if err != nil {
		t.Fatal(err)
	}

	d.Detach(old)
	if len(sender.sent) != 2 {
		t.Fatal("stale handle canceled the new request")
	}
	d.HandleLogResult("node", &agentv1.LogResult{RequestId: req.OperationID, EndedReason: "eof"})
	if ev := <-current.Events; ev.LogResult == nil || ev.LogResult.EndedReason != "eof" {
		t.Fatal("stale handle interrupted the new stream")
	}
}

func TestLongLogStreamUsesDispatchedDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDispatcher(&fakeAgentSender{})
		h, err := d.DispatchLogs(t.Context(), &LogRequest{MachineID: "node", FilePath: "/app.log", Follow: true, MaxDurationS: 7200}, DispatchMetadata{})
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Hour)
		synctest.Wait()
		if d.getRequest(h.RequestID) == nil {
			t.Fatal("expired before the hour-long stream could finish")
		}
		time.Sleep(16 * time.Second)
		synctest.Wait()
		if d.getRequest(h.RequestID) != nil || (<-h.Events).Err != ErrInterrupted {
			t.Fatal("missing result did not retire after grace period")
		}
	})
}
