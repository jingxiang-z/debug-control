package dispatcher

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/jingxiang-z/sreplane/internal/controlplane/auditlog"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

type testDeliveryStore struct {
	*capturingAuditSink
	pending             auditlog.Pending
	outcome             auditlog.Outcome
	discarded           string
	beginErr, commitErr error
}

func (s *testDeliveryStore) BeginAudit(_ context.Context, p auditlog.Pending) error {
	s.pending = p
	return s.beginErr
}
func (s *testDeliveryStore) DiscardAudit(_ context.Context, id string) error {
	s.discarded = id
	return nil
}
func (s *testDeliveryStore) MarkCanceled(context.Context, string, string) error { return nil }
func (s *testDeliveryStore) CompleteAudit(_ context.Context, o auditlog.Outcome) error {
	s.outcome = o
	return s.commitErr
}

func TestAuditReplayAfterRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sender := &fakeAgentSender{}
		store := &testDeliveryStore{commitErr: errors.New("postgres unavailable")}
		cfg := Config{AgentSender: sender, AuditSink: store}
		d := New(cfg)
		req := &ExecRequest{MachineID: "host", OperationID: "reused", Command: "true"}
		first, err := d.DispatchExec(t.Context(), req, DispatchMetadata{Actor: "original"})
		if err != nil {
			t.Fatal(err)
		}
		id := sender.sent[0].GetExecRequest().AuditId
		if id == "" || store.pending.ID != id || store.pending.Actor != "original" {
			t.Fatal(store.pending)
		}
		result := &agentv1.ExecResult{RequestId: req.OperationID, AuditId: id, BytesStdout: 15}
		d.HandleExecResult("host", result)
		synctest.Wait()
		if (<-first.Events).ExecResult == nil || len(sender.sent) != 1 || store.outcome.ID != id {
			t.Fatal("failed commit acknowledged or missing live result")
		}

		store.commitErr = nil
		d = New(cfg)
		second, err := d.DispatchExec(t.Context(), req, DispatchMetadata{Actor: "other"})
		if err != nil {
			t.Fatal(err)
		}
		if store.pending.ID == id {
			t.Fatal("dispatch reused audit ID")
		}
		store.outcome = auditlog.Outcome{}
		d.HandleExecResult("host", result)
		d.HandleAuditReplay("host", &agentv1.AuditReplay{Result: &agentv1.AuditReplay_ExecResult{ExecResult: result}}, sender)
		synctest.Wait()
		if len(sender.sent) != 3 || sender.sent[2].GetAuditAck().GetAuditId() != id || store.outcome.ID != id || store.outcome.Bytes != 15 || store.outcome.Machine != "host" {
			t.Fatal("missing replay confirmation", store.outcome)
		}
		select {
		case <-second.Events:
			t.Fatal("old outcome delivered to new caller")
		default:
		}
		d.HandleExecResult("host", &agentv1.ExecResult{RequestId: req.OperationID, AuditId: store.pending.ID})
		synctest.Wait()
		if (<-second.Events).ExecResult == nil {
			t.Fatal("missing second result")
		}
	})
}

func TestDurableAdmissionFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sender := &fakeAgentSender{}
		store := &testDeliveryStore{beginErr: errors.New("postgres unavailable")}
		d := New(Config{AgentSender: sender, AuditSink: store})
		req := &ExecRequest{MachineID: "host", OperationID: "same", Command: "true"}
		if _, err := d.DispatchExec(t.Context(), req, DispatchMetadata{}); !errors.Is(err, store.beginErr) || len(sender.sent) != 0 {
			t.Fatal("dispatched without metadata")
		}
		store.beginErr = nil
		sender.err = errors.New("session gone")
		if _, err := d.DispatchExec(t.Context(), req, DispatchMetadata{}); !errors.Is(err, sender.err) {
			t.Fatal(err)
		}
		synctest.Wait()
		if store.discarded == "" || store.discarded != store.pending.ID || d.getRequest("same") != nil {
			t.Fatal("failed dispatch leaked metadata")
		}
	})
}
