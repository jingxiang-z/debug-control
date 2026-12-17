package dispatcher

import (
	"cmp"
	"context"
	"errors"
	"math"
	"time"

	"github.com/jingxiang-z/sreplane/internal/controlplane/agentserver"
	"github.com/jingxiang-z/sreplane/internal/controlplane/auditlog"
	"github.com/jingxiang-z/sreplane/internal/operation"
)

const (
	auditActorUnknown = "unknown"
	auditWriteTimeout = 5 * time.Second
)

// AuditSink persists completed request metadata.
type AuditSink interface {
	RecordExec(ctx context.Context, rec auditlog.ExecRecord) error
	RecordLog(ctx context.Context, rec auditlog.LogRecord) error
}

type auditMetadata struct {
	deliveryID string
	session    agentserver.Session
	machine    string
	actor      string
	command    string
	args       []string
	logSource  string
	canceledBy string
	canceledAt time.Time
}

func (d *Dispatcher) recordCancellation(state *requestState, actor string) {
	if actor == "" || state.metadata.canceledBy != "" {
		return
	}
	state.metadata.canceledBy = actor
	state.metadata.canceledAt = time.Now()
	if d.delivery == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), auditWriteTimeout)
	defer cancel()
	if err := d.delivery.MarkCanceled(ctx, state.metadata.deliveryID, actor); err != nil {
		d.logger.Warn("failed to persist cancellation attribution", "error", err)
	}
}

func (d *Dispatcher) recordOutcome(state *requestState, event Event) {
	switch {
	case errors.Is(event.Err, ErrRejected):
		d.recordFailure(state, operation.Denied)
	case event.Err != nil:
		d.recordFailure(state, operation.Error)
	case event.ExecResult != nil:
		d.recordExecAudit(event.ExecResult, state.metadata)
	case event.LogResult != nil:
		d.recordLogAudit(event.LogResult, state.metadata)
	}
}

func (d *Dispatcher) recordFailure(state *requestState, result string) {
	if state.kind == requestKindExec {
		d.recordExecAudit(&ExecResult{OperationID: state.id, Note: result, ExitCode: -1}, state.metadata)
	} else {
		d.recordLogAudit(&LogResult{OperationID: state.id, EndedReason: result}, state.metadata)
	}
}

func (d *Dispatcher) recordExecAudit(outcome *ExecResult, meta auditMetadata) {
	if d.auditSink == nil || outcome == nil {
		return
	}

	start, end := auditTimes(outcome.StartUnixMs, outcome.EndUnixMs)

	rec := auditlog.ExecRecord{
		Actor:            cmp.Or(meta.actor, auditActorUnknown),
		Machine:          cmp.Or(meta.machine, "unknown"),
		Command:          meta.command,
		Args:             meta.args,
		Result:           cmp.Or(outcome.Note, operation.Error),
		ExitCode:         outcome.ExitCode,
		BytesTransferred: clampUintToInt(outcome.BytesStdout + outcome.BytesStderr),
		StartTime:        start,
		EndTime:          end,
		RecordedAt:       time.Now().UTC(),
		RequestID:        outcome.OperationID,
	}

	if meta.canceledBy != "" {
		rec.CancellationActor = meta.canceledBy
		rec.OriginalActor = meta.actor
		rec.TimeToKillMs = int(time.Since(meta.canceledAt).Milliseconds())
	}
	if meta.deliveryID != "" {
		d.complete(meta.session, auditlog.Outcome{ID: meta.deliveryID, Machine: rec.Machine, RequestID: rec.RequestID, Action: "exec", Result: rec.Result, ExitCode: &rec.ExitCode, Bytes: rec.BytesTransferred, Start: start, End: end})
		return
	}
	d.writeExecAudit(rec)
}

func (d *Dispatcher) recordLogAudit(outcome *LogResult, meta auditMetadata) {
	if d.auditSink == nil || outcome == nil {
		return
	}

	start, end := auditTimes(outcome.StartUnixMs, outcome.EndUnixMs)

	rec := auditlog.LogRecord{
		Actor:            cmp.Or(meta.actor, auditActorUnknown),
		Machine:          cmp.Or(meta.machine, "unknown"),
		Source:           cmp.Or(meta.logSource, "unknown"),
		Result:           cmp.Or(outcome.EndedReason, operation.Error),
		BytesTransferred: clampUintToInt(outcome.BytesSent),
		StartTime:        start,
		EndTime:          end,
		RecordedAt:       time.Now().UTC(),
		RequestID:        outcome.OperationID,
	}

	if meta.canceledBy != "" {
		rec.CancellationActor = meta.canceledBy
		rec.OriginalActor = meta.actor
		rec.TimeToKillMs = int(time.Since(meta.canceledAt).Milliseconds())
	}
	if meta.deliveryID != "" {
		d.complete(meta.session, auditlog.Outcome{ID: meta.deliveryID, Machine: rec.Machine, RequestID: rec.RequestID, Action: "logs", Result: rec.Result, Bytes: rec.BytesTransferred, Start: start, End: end})
		return
	}
	d.writeLogAudit(rec)
}

func (d *Dispatcher) writeExecAudit(rec auditlog.ExecRecord) {
	if d.auditSink == nil {
		return
	}
	go d.persistAudit(func(ctx context.Context) error {
		return d.auditSink.RecordExec(ctx, rec)
	}, rec.RequestID, "exec")
}

func (d *Dispatcher) writeLogAudit(rec auditlog.LogRecord) {
	if d.auditSink == nil {
		return
	}
	go d.persistAudit(func(ctx context.Context) error {
		return d.auditSink.RecordLog(ctx, rec)
	}, rec.RequestID, "logs")
}

func (d *Dispatcher) persistAudit(write func(ctx context.Context) error, requestID, action string) {
	ctx, cancel := context.WithTimeout(context.Background(), auditWriteTimeout)
	defer cancel()
	if err := write(ctx); err != nil {
		d.logger.Warn("failed to persist audit record",
			"request_id", requestID,
			"action", action,
			"error", err,
		)
	}
}

func auditTimes(startMs, endMs int64) (time.Time, time.Time) {
	start, end := unixMillisOrNow(startMs), unixMillisOrNow(endMs)
	if end.Before(start) {
		end = start
	}
	return start, end
}

func unixMillisOrNow(ms int64) time.Time {
	if ms <= 0 {
		return time.Now().UTC()
	}
	return time.UnixMilli(ms).UTC()
}

func clampUintToInt(value uint64) int64 {
	if value > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(value)
}

// RecordDenied records verified identity and request metadata without dispatching work.
func (d *Dispatcher) RecordDenied(op Attempt) {
	now := time.Now().UTC()
	if op.Source != "" {
		d.writeLogAudit(auditlog.LogRecord{RequestID: op.OperationID, Actor: op.Actor, Machine: op.MachineID, Source: op.Source, Result: operation.Denied, StartTime: now, EndTime: now, RecordedAt: now})
		return
	}
	d.writeExecAudit(auditlog.ExecRecord{RequestID: op.OperationID, Actor: op.Actor, Machine: op.MachineID, Command: op.Command, Args: op.Args, Result: operation.Denied, ExitCode: -1, StartTime: now, EndTime: now, RecordedAt: now})
}
