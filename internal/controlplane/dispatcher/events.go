package dispatcher

import (
	"fmt"
	"strings"

	"github.com/jingxiang-z/sreplane/internal/controlplane/agentserver"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

// Ensure Dispatcher implements the agentserver.MessageHandler interface.
var _ agentserver.MessageHandler = (*Dispatcher)(nil)

// Route agent responses only to the request owned by this machine. Control
// errors and negative acknowledgements can terminate either operation kind.
func (d *Dispatcher) deliverAgentEvent(machineID, requestID string, event Event) {
	state := d.getRequest(requestID)
	if state == nil {
		d.logger.Debug("dropping event for unknown request", "request_id", requestID)
		return
	}
	if state.metadata.machine != machineID ||
		(state.kind != requestKindExec && (event.ExecChunk != nil || event.ExecResult != nil)) ||
		(state.kind != requestKindLogs && (event.LogChunk != nil || event.LogResult != nil)) {
		d.logger.Warn("dropping mismatched agent response", "request_id", requestID, "machine", machineID)
		return
	}
	d.deliverEvent(state, event)
}

func (d *Dispatcher) deliverEvent(state *requestState, event Event) {
	state.mu.Lock()
	defer state.mu.Unlock()
	// A concurrent completion may have retired this request and reused its ID.
	if d.getRequest(state.id) != state || state.session != nil && state.session.Context().Err() != nil {
		return
	}
	if event.auditID != "" && event.auditID != state.metadata.deliveryID {
		return
	}
	terminal := event.Err != nil || event.ExecResult != nil || event.LogResult != nil
	if terminal {
		d.recordOutcome(state, event)
	}
	if !state.detached {
		select {
		case state.events <- event:
		default:
			// A stalled reader must never block the shared agent receive loop.
			state.detachLocked()
			if !terminal && state.kind == requestKindLogs && state.session != nil {
				go d.cancelDetached(state)
			}
		}
	}
	if terminal {
		d.finishLocked(state)
	}
}

// HandleAgentAck routes ACK/NACK responses.
func (d *Dispatcher) HandleAgentAck(machineID string, ack *agentv1.Ack) {
	if ack == nil || ack.GetOk() {
		return
	}
	d.deliverAgentEvent(machineID, ack.GetRequestId(), Event{Err: fmt.Errorf("%w: %s", ErrRejected, ack.GetReason())})
}

// HandleAgentCtrlError forwards control-plane level errors from the agent.
func (d *Dispatcher) HandleAgentCtrlError(machineID string, ctrlErr *agentv1.CtrlError) {
	if ctrlErr == nil {
		return
	}
	d.deliverAgentEvent(machineID, ctrlErr.GetRequestId(), Event{Err: fmt.Errorf("%w: %s", ErrInterrupted, ctrlErr.GetMessage())})
}

// HandleExecChunk streams execution output.
func (d *Dispatcher) HandleExecChunk(machineID string, chunk *agentv1.ExecChunk) {
	if chunk == nil {
		return
	}
	d.deliverAgentEvent(machineID, chunk.GetRequestId(), Event{ExecChunk: &ExecChunk{
		Stream: strings.ToLower(chunk.Stream.String()),
		Data:   chunk.Data,
		Seq:    chunk.Seq,
	}})
}

// HandleExecResult streams execution completion and closes the request.
func (d *Dispatcher) HandleExecResult(machineID string, outcome *agentv1.ExecResult) {
	if outcome == nil {
		return
	}
	d.deliverAgentEvent(machineID, outcome.RequestId, Event{auditID: outcome.AuditId, ExecResult: fromExecResult(outcome)})
}

func fromExecResult(outcome *agentv1.ExecResult) *ExecResult {
	return &ExecResult{
		OperationID:     outcome.RequestId,
		ExitCode:        outcome.ExitCode,
		Note:            outcome.Note,
		BytesStdout:     outcome.BytesStdout,
		BytesStderr:     outcome.BytesStderr,
		TruncatedStdout: outcome.TruncatedStdout,
		TruncatedStderr: outcome.TruncatedStderr,
		StartUnixMs:     outcome.StartUnixMs,
		EndUnixMs:       outcome.EndUnixMs,
	}
}

// HandleLogChunk streams log data.
func (d *Dispatcher) HandleLogChunk(machineID string, chunk *agentv1.LogChunk) {
	if chunk == nil {
		return
	}
	d.deliverAgentEvent(machineID, chunk.GetRequestId(), Event{LogChunk: &LogChunk{Data: chunk.Data, Seq: chunk.Seq}})
}

// HandleLogResult streams log completion and closes the request.
func (d *Dispatcher) HandleLogResult(machineID string, outcome *agentv1.LogResult) {
	if outcome == nil {
		return
	}
	d.deliverAgentEvent(machineID, outcome.RequestId, Event{auditID: outcome.AuditId, LogResult: fromLogResult(outcome)})
}

func fromLogResult(outcome *agentv1.LogResult) *LogResult {
	return &LogResult{
		OperationID: outcome.RequestId,
		BytesSent:   outcome.BytesSent,
		Truncated:   outcome.Truncated,
		EndedReason: outcome.EndedReason,
		StartUnixMs: outcome.StartUnixMs,
		EndUnixMs:   outcome.EndUnixMs,
	}
}
