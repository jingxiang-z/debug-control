package dispatcher

import (
	"context"

	"github.com/google/uuid"
	"github.com/jingxiang-z/sreplane/internal/controlplane/agentserver"
	"github.com/jingxiang-z/sreplane/internal/controlplane/auditlog"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

// A durable sink stores identity before dispatch so a later session can retry
// an outcome without trusting identity or command metadata from the agent.
type deliveryStore interface {
	BeginAudit(context.Context, auditlog.Pending) error
	DiscardAudit(context.Context, string) error
	MarkCanceled(context.Context, string, string) error
	CompleteAudit(context.Context, auditlog.Outcome) error
}

func (d *Dispatcher) prepareAudit(ctx context.Context, state *requestState, msg *agentv1.LinkMsg) error {
	meta := &state.metadata
	meta.deliveryID = uuid.NewString()
	meta.session = state.session
	pending := auditlog.Pending{ID: meta.deliveryID, Machine: meta.machine, RequestID: state.id, Actor: meta.actor, Command: meta.command, Args: meta.args, Source: meta.logSource}
	if state.kind == requestKindExec {
		pending.Action = "exec"
		msg.GetExecRequest().AuditId = pending.ID
	} else {
		pending.Action = "logs"
		msg.GetLogRequest().AuditId = pending.ID
	}
	ctx, cancel := context.WithTimeout(ctx, auditWriteTimeout)
	defer cancel()
	return d.delivery.BeginAudit(ctx, pending)
}

func (d *Dispatcher) discardAudit(id, deliveryID string) {
	go d.persistAudit(func(ctx context.Context) error { return d.delivery.DiscardAudit(ctx, deliveryID) }, id, "discard")
}

func (d *Dispatcher) complete(session agentserver.Session, o auditlog.Outcome) {
	go d.persistAudit(func(ctx context.Context) error {
		if err := d.delivery.CompleteAudit(ctx, o); err != nil {
			return err
		}
		ack := &agentv1.AuditAck{AuditId: o.ID}
		if err := session.Send(ctx, &agentv1.LinkMsg{Kind: &agentv1.LinkMsg_AuditAck{AuditAck: ack}}); err != nil {
			d.logger.Debug("audit committed but acknowledgment failed", "audit_id", o.ID, "err", err)
		}
		return nil
	}, o.RequestID, o.Action)
}

// HandleAuditReplay never looks up a live request by its reusable operation ID.
func (d *Dispatcher) HandleAuditReplay(machine string, replay *agentv1.AuditReplay, session agentserver.Session) {
	if d.delivery == nil {
		return
	}
	meta := auditMetadata{machine: machine, session: session}
	if r := replay.GetExecResult(); r != nil && uuid.Validate(r.AuditId) == nil {
		meta.deliveryID = r.AuditId
		d.recordExecAudit(fromExecResult(r), meta)
	} else if r := replay.GetLogResult(); r != nil && uuid.Validate(r.AuditId) == nil {
		meta.deliveryID = r.AuditId
		d.recordLogAudit(fromLogResult(r), meta)
	}
}
