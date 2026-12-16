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
	agentv1 "github.com/jingxiang-z/sreplane/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/sreplane/pkg/proto/common/v1"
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

	chunk := &commonv1.ExecChunk{
		RequestId: handle.RequestID,
		Stream:    commonv1.ExecStream_STDOUT,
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

	trailer := &commonv1.ExecTrailer{
		RequestId: handle.RequestID,
		ExitCode:  0,
		Note:      "ok",
	}
	d.HandleExecTrailer("machine-1", trailer)

	select {
	case ev := <-eventCh:
		if ev.ExecResult == nil || ev.ExecResult.Note != "ok" {
			t.Fatalf("expected exec trailer event, got %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for exec trailer")
	}

	// Channel should close after trailer
	select {
	case _, ok := <-handle.Events:
		if ok {
			t.Fatal("expected events channel to be closed after trailer")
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

	d.HandleAgentAck("machine-1", &commonv1.Ack{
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

	accepted, err := d.Cancel(handle.RequestID)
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
	if sender.sent[1].GetCancelReq() == nil {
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

	handle, err := d.DispatchExec(context.Background(), req, DispatchMetadata{Actor: "alice"})
	if err != nil {
		t.Fatalf("DispatchExec failed: %v", err)
	}

	d.HandleExecTrailer("machine-a", &commonv1.ExecTrailer{
		RequestId:    handle.RequestID,
		ExitCode:     0,
		BytesStdout:  128,
		BytesStderr:  2,
		StartUnixMs:  1_000,
		EndUnixMs:    2_000,
		Note:         "",
		ResolvedPath: "/usr/bin/uname",
	})

	select {
	case rec := <-sink.execCh:
		if rec.Actor != "alice" {
			t.Fatal("missing actor")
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

	d.HandleLogTrailer("machine-b", &commonv1.LogTrailer{
		RequestId:   handle.RequestID,
		BytesSent:   2048,
		EndedReason: "",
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
		if rec.Result != "ok" {
			t.Fatalf("expected ok result, got %s", rec.Result)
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
	sendExecChunk := func(d *Dispatcher, machine string) { d.HandleExecChunk(machine, &commonv1.ExecChunk{RequestId: id}) }
	sendExecTrailer := func(d *Dispatcher, machine string) {
		d.HandleExecTrailer(machine, &commonv1.ExecTrailer{RequestId: id})
	}
	sendLogChunk := func(d *Dispatcher, machine string) { d.HandleLogChunk(machine, &commonv1.LogChunk{RequestId: id}) }
	sendLogTrailer := func(d *Dispatcher, machine string) { d.HandleLogTrailer(machine, &commonv1.LogTrailer{RequestId: id}) }

	for _, tc := range []struct {
		name    string
		kind    requestKind
		machine string
		send    func(*Dispatcher, string)
	}{
		{"foreign exec chunk", requestKindExec, "other", sendExecChunk},
		{"foreign exec trailer", requestKindExec, "other", sendExecTrailer},
		{"foreign log chunk", requestKindLogs, "other", sendLogChunk},
		{"foreign log trailer", requestKindLogs, "other", sendLogTrailer},
		{"log chunk for exec", requestKindExec, "owner", sendLogChunk},
		{"log trailer for exec", requestKindExec, "owner", sendLogTrailer},
		{"exec chunk for logs", requestKindLogs, "owner", sendExecChunk},
		{"exec trailer for logs", requestKindLogs, "owner", sendExecTrailer},
		{"foreign nack", requestKindExec, "other", func(d *Dispatcher, machine string) {
			d.HandleAgentAck(machine, &commonv1.Ack{RequestId: id, Ok: false})
		}},
		{"foreign error", requestKindLogs, "other", func(d *Dispatcher, machine string) {
			d.HandleAgentCtrlError(machine, &commonv1.CtrlError{RequestId: id})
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
					sendExecTrailer(d, "owner")
				} else {
					sendLogTrailer(d, "owner")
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
	d.AbortRequest("id", context.Canceled)
	current, err := d.registerRequest("id", "second", requestKindLogs, auditMetadata{})
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a response validated just before the first request was aborted.
	d.deliverEvent("id", old, &Event{ExecResult: &ExecResult{OperationID: "id"}})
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
			d.HandleLogChunk("owner", &commonv1.LogChunk{RequestId: "id"})
		}},
		{"blocked trailer", func(d *Dispatcher) {
			d.HandleLogTrailer("owner", &commonv1.LogTrailer{RequestId: "id"})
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
					d.HandleLogChunk("owner", &commonv1.LogChunk{RequestId: "id"})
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
				go d.AbortRequest("id", context.Canceled)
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
		wg.Go(func() { d.AbortRequest("id", context.Canceled) })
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
		{0, 0, 300, 4 << 20}, {10, 512, 10, 512}, {301, 5 << 20, 300, 4 << 20},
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
		exec, logs := sender.sent[0].GetExecReq(), sender.sent[1].GetLogReq()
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
		d.HandleExecChunk("node", &commonv1.ExecChunk{RequestId: "same"})
	}
	if len(sender.sent) != 1 {
		t.Fatal("disconnect cancelled a command")
	}
	if _, err := d.DispatchExec(t.Context(), req, DispatchMetadata{}); err == nil {
		t.Fatal("reused active ID")
	}
	d.HandleExecTrailer("node", &commonv1.ExecTrailer{RequestId: "same", Note: "ok"})
	select {
	case r := <-sink.execCh:
		if r.Actor != "alice" || r.Command != "uptime" || r.Result != "ok" {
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
		time.Sleep(operationLifetime + time.Second)
		synctest.Wait()
		if ev := <-h.Events; ev.Err == nil || d.getRequest(h.RequestID) != nil {
			t.Fatalf("expected interrupted operation, got %+v", ev)
		}
	})
}
