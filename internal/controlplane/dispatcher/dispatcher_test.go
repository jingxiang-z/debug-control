package dispatcher

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	apiv1 "github.com/jingxiang-z/debug-control/pkg/proto/api/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
)

type fakeAgentSender struct {
	mu      sync.Mutex
	sent    []*agentv1.LinkMsg
	lastDst string
	err     error
}

func (f *fakeAgentSender) SendToAgent(machine string, msg *agentv1.LinkMsg) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.lastDst = machine
	f.sent = append(f.sent, msg)
	return nil
}

func newTestDispatcher(sender AgentSender) *Dispatcher {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	return New(Config{
		AgentSender: sender,
		Logger:      logger,
	})
}

func TestDispatcherExecHappyPath(t *testing.T) {
	sender := &fakeAgentSender{}
	d := newTestDispatcher(sender)

	req := &apiv1.ExecCommandReq{
		MachineId: "machine-1",
		Command:   "echo",
		Args:      []string{"hello"},
	}

	handle, err := d.DispatchExec(context.Background(), req)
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
		if ev.ExecChunk == nil || string(ev.ExecChunk.GetData()) != "test" {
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
		if ev.ExecTrailer == nil || ev.ExecTrailer.GetNote() != "ok" {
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

	req := &apiv1.ExecCommandReq{
		MachineId: "machine-1",
		Command:   "uname",
	}
	handle, err := d.DispatchExec(context.Background(), req)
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

	req := &apiv1.LogsReq{
		MachineId: "machine-1",
		Source:    &apiv1.LogsReq_FilePath{FilePath: "/var/log/syslog"},
	}
	handle, err := d.DispatchLogs(context.Background(), req)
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
