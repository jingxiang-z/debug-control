package dispatcher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jingxiang-z/sreplane/internal/controlplane/agentserver"
	"github.com/jingxiang-z/sreplane/internal/controlplane/auditlog"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

var (
	ErrAuditUnavailable = errors.New("audit storage unavailable")
	ErrInvalidOperation = errors.New("invalid operation")
	ErrAlreadyActive    = errors.New("operation ID already active")
	ErrRejected         = errors.New("agent rejected operation")
	ErrInterrupted      = errors.New("operation interrupted")
	ErrNotConnected     = agentserver.ErrNotConnected
)

// AgentSender is implemented by types that can send messages to connected agents.
type AgentSender interface {
	Session(machine string) (agentserver.Session, error)
}

// AuditSink persists completed request metadata.
type AuditSink interface {
	RecordExec(ctx context.Context, rec auditlog.ExecRecord) error
	RecordLog(ctx context.Context, rec auditlog.LogRecord) error
}

// Event represents a response emitted by an agent for a specific request.
type Event struct {
	auditID    string
	ExecChunk  *ExecChunk
	ExecResult *ExecResult
	LogChunk   *LogChunk
	LogResult  *LogResult
	Err        error
}

// StreamHandle exposes the request ID and event channel for a dispatched request.
type StreamHandle struct {
	RequestID string
	Events    <-chan Event
	state     *requestState
}

// DispatchMetadata carries pre-authorized identity.
type DispatchMetadata struct {
	Actor string
}

type requestKind int

const (
	requestKindExec requestKind = iota
	requestKindLogs
)

const (
	auditActorUnknown = "unknown"
	auditWriteTimeout = 5 * time.Second
	operationLifetime = 300*time.Second + 15*time.Second
)

type requestState struct {
	mu        sync.Mutex // serializes delivery and closure of this request only
	kind      requestKind
	machineID string
	events    chan Event
	session   agentserver.Session
	stop      func()
	detached  bool
	metadata  auditMetadata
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

// Dispatcher routes operations to connected agents and funnels agent responses back.
type Dispatcher struct {
	logger      *slog.Logger
	agentSender AgentSender
	auditSink   AuditSink
	delivery    deliveryStore

	mu       sync.RWMutex
	requests map[string]*requestState
}

// Config encapsulates Dispatcher dependencies.
type Config struct {
	AgentSender AgentSender
	AuditSink   AuditSink
	Logger      *slog.Logger
}

// New creates a Dispatcher wired to the provided dependencies (typically agentserver.Server).
func New(cfg Config) *Dispatcher {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	delivery, _ := cfg.AuditSink.(deliveryStore)
	return &Dispatcher{
		delivery:    delivery,
		logger:      logger.With("component", "dispatcher"),
		agentSender: cfg.AgentSender,
		auditSink:   cfg.AuditSink,
		requests:    make(map[string]*requestState),
	}
}

// Bound every dispatch, including requests from clients that omit limits.
func bounded[T uint32 | uint64](requested, maximum T) T {
	if requested == 0 || requested > maximum {
		return maximum
	}
	return requested
}

// DispatchExec sends an Exec request to the target agent and returns a handle for streaming responses.
func (d *Dispatcher) DispatchExec(ctx context.Context, req *ExecRequest, meta DispatchMetadata) (*StreamHandle, error) {
	if req.MachineID == "" {
		return nil, fmt.Errorf("%w: machine_id is required", ErrInvalidOperation)
	}
	if req.Command == "" {
		return nil, fmt.Errorf("%w: command is required", ErrInvalidOperation)
	}

	requestID := req.OperationID
	if requestID == "" {
		requestID = uuid.NewString()
	}

	actor := nonEmpty(strings.TrimSpace(meta.Actor), auditActorUnknown)

	auditMeta := auditMetadata{
		actor:   actor,
		command: req.Command,
		args:    copyStrings(req.Args),
	}

	state, err := d.registerRequest(requestID, req.MachineID, requestKindExec, auditMeta)
	if err != nil {
		return nil, err
	}

	msg := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_ExecRequest{
			ExecRequest: &agentv1.ExecRequest{
				RequestId:      requestID,
				MachineId:      req.MachineID,
				Command:        req.Command,
				Args:           req.Args,
				TimeoutSec:     bounded(req.TimeoutSec, 300),
				MaxOutputBytes: bounded(req.MaxOutputBytes, 4<<20),
				Actor:          actor,
			},
		},
	}

	return d.send(ctx, requestID, state, msg)
}

// DispatchLogs sends a Logs request to the target agent and returns a streaming handle.
func (d *Dispatcher) DispatchLogs(ctx context.Context, req *LogRequest, meta DispatchMetadata) (*StreamHandle, error) {
	if req.MachineID == "" {
		return nil, fmt.Errorf("%w: machine_id is required", ErrInvalidOperation)
	}

	hasFile := req.FilePath != ""
	hasJournal := req.JournalUnit != ""
	if !hasFile && !hasJournal {
		return nil, fmt.Errorf("%w: either file_path or journal_unit must be specified", ErrInvalidOperation)
	}
	if hasFile && req.SinceUnixMs != 0 {
		return nil, fmt.Errorf("%w: since requires a journal unit", ErrInvalidOperation)
	}
	if hasFile && hasJournal {
		return nil, fmt.Errorf("%w: file_path and journal_unit are mutually exclusive", ErrInvalidOperation)
	}

	requestID := req.OperationID
	if requestID == "" {
		requestID = uuid.NewString()
	}

	source := ""
	if hasFile {
		source = "file:" + req.FilePath
	} else {
		source = "journal:" + req.JournalUnit
	}

	actor := nonEmpty(strings.TrimSpace(meta.Actor), auditActorUnknown)

	auditMeta := auditMetadata{
		actor:     actor,
		logSource: source,
	}

	state, err := d.registerRequest(requestID, req.MachineID, requestKindLogs, auditMeta)
	if err != nil {
		return nil, err
	}

	msg := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_LogRequest{
			LogRequest: &agentv1.LogRequest{
				RequestId:          requestID,
				MachineId:          req.MachineID,
				TailLines:          min(req.TailLines, 10000),
				SinceUnixMs:        req.SinceUnixMs,
				Follow:             req.Follow,
				MaxDurationS:       bounded(req.MaxDurationS, 300),
				MaxBytes:           bounded(req.MaxBytes, 4<<20),
				MaxRateBytesPerSec: 1 << 20,
				Actor:              actor,
			},
		},
	}

	if hasFile {
		msg.GetLogRequest().Source = &agentv1.LogRequest_FilePath{FilePath: req.FilePath}
	} else {
		msg.GetLogRequest().Source = &agentv1.LogRequest_JournalUnit{JournalUnit: req.JournalUnit}
	}

	return d.send(ctx, requestID, state, msg)
}

func (d *Dispatcher) send(ctx context.Context, id string, state *requestState, msg *agentv1.LinkMsg) (*StreamHandle, error) {
	session, err := d.agentSender.Session(state.machineID)
	if err != nil {
		d.abort(id, state, nil)
		return nil, err
	}
	// The session owns the operation even after the HTTP request ends. Leave
	// time for the agent to stop the task and report a result after its limit.
	state.mu.Lock()
	if d.getRequest(id) != state {
		state.mu.Unlock()
		return nil, ErrInterrupted
	}
	state.session = session
	if d.delivery != nil {
		if err := d.prepareAudit(ctx, id, state, msg); err != nil {
			d.finishLocked(id, state)
			state.mu.Unlock()
			return nil, fmt.Errorf("%w: %w", ErrAuditUnavailable, err)
		}
	}
	err = session.Send(ctx, msg)
	if err != nil {
		if d.delivery != nil {
			go d.persistAudit(func(ctx context.Context) error { return d.delivery.DiscardAudit(ctx, state.metadata.deliveryID) }, id, "discard")
		}
		d.finishLocked(id, state)
		state.mu.Unlock()
		return nil, err
	}
	lifetime, release := context.WithTimeout(session.Context(), operationLifetime)
	stop := context.AfterFunc(lifetime, func() {
		d.abort(id, state, ErrInterrupted)
	})
	state.stop = func() { stop(); release() }
	state.mu.Unlock()
	return &StreamHandle{RequestID: id, Events: state.events, state: state}, nil
}

// Cancel records who requested cancellation when the agent session accepts it.
func (d *Dispatcher) Cancel(id, actor string) (bool, error) {
	state := d.getRequest(id)
	if state == nil {
		return false, nil
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if d.getRequest(id) != state || state.session == nil {
		return false, nil
	}
	if err := state.cancel(id); err != nil {
		return false, err
	}
	if actor != "" && state.metadata.canceledBy == "" {
		state.metadata.canceledBy = actor
		state.metadata.canceledAt = time.Now()
		if d.delivery != nil {
			ctx, cancel := context.WithTimeout(context.Background(), auditWriteTimeout)
			defer cancel()
			if err := d.delivery.MarkCanceled(ctx, state.metadata.deliveryID, actor); err != nil {
				d.logger.Warn("failed to persist cancellation attribution", "error", err)
			}
		}
	}
	return true, nil
}

func (state *requestState) cancel(id string) error {
	return state.session.Send(context.Background(), &agentv1.LinkMsg{Kind: &agentv1.LinkMsg_CancelRequest{CancelRequest: &agentv1.CancelRequest{RequestId: id}}})
}

// Detach stops delivery but keeps the request registered for the final audit.
// Commands run to completion. Log collection ends when the reader leaves.
func (d *Dispatcher) Detach(h *StreamHandle) {
	state := h.state
	state.mu.Lock()
	defer state.mu.Unlock()
	if d.getRequest(h.RequestID) != state || state.detached {
		return
	}
	state.detached = true
	close(state.events)
	if state.kind == requestKindLogs && state.metadata.canceledBy == "" {
		_ = state.cancel(h.RequestID)
	}
}

func (d *Dispatcher) abort(requestID string, state *requestState, err error) {
	state.mu.Lock()
	defer state.mu.Unlock()
	if d.getRequest(requestID) != state {
		return
	}
	if errors.Is(err, ErrInterrupted) && state.metadata.deliveryID == "" {
		d.recordFailure(requestID, state, "interrupted")
	}
	if err != nil && !state.detached {
		select {
		case state.events <- Event{Err: err}:
		default:
		}
	}
	d.finishLocked(requestID, state)
}

func (d *Dispatcher) registerRequest(requestID, machineID string, kind requestKind, metadata auditMetadata) (*requestState, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if _, exists := d.requests[requestID]; exists {
		return nil, ErrAlreadyActive
	}

	metadata.machine = machineID

	state := &requestState{
		kind:      kind,
		machineID: machineID,
		events:    make(chan Event, 32),
		metadata:  metadata,
	}
	d.requests[requestID] = state
	return state, nil
}

func (d *Dispatcher) getRequest(requestID string) *requestState {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.requests[requestID]
}

// Route agent responses only to the request owned by this machine. Control
// errors and negative acknowledgements can terminate either operation kind.
func (d *Dispatcher) deliverAgentEvent(machineID, requestID string, event Event) {
	state := d.getRequest(requestID)
	if state == nil {
		d.logger.Debug("dropping event for unknown request", "request_id", requestID)
		return
	}
	if state.machineID != machineID ||
		(state.kind != requestKindExec && (event.ExecChunk != nil || event.ExecResult != nil)) ||
		(state.kind != requestKindLogs && (event.LogChunk != nil || event.LogResult != nil)) {
		d.logger.Warn("dropping mismatched agent response", "request_id", requestID, "machine", machineID)
		return
	}
	d.deliverEvent(requestID, state, &event)
}

func (d *Dispatcher) deliverEvent(requestID string, state *requestState, event *Event) {
	state.mu.Lock()
	defer state.mu.Unlock()
	// A concurrent completion may have retired this request and reused its ID.
	if d.getRequest(requestID) != state || state.session != nil && state.session.Context().Err() != nil {
		return
	}
	if event.auditID != "" && event.auditID != state.metadata.deliveryID {
		return
	}
	if event.Err != nil {
		result := "error"
		if errors.Is(event.Err, ErrRejected) {
			result = "denied"
		}
		d.recordFailure(requestID, state, result)
	}
	if event.ExecResult != nil {
		d.recordExecAudit(event.ExecResult, state.metadata)
	}
	if event.LogResult != nil {
		d.recordLogAudit(event.LogResult, state.metadata)
	}
	terminal := event.Err != nil || event.ExecResult != nil || event.LogResult != nil
	if !state.detached {
		select {
		case state.events <- *event:
		default:
			// A stalled reader must never block the shared agent receive loop.
			state.detached = true
			close(state.events)
			if !terminal && state.kind == requestKindLogs && state.session != nil {
				go d.cancelDetached(requestID, state)
			}
		}
	}
	if terminal {
		d.finishLocked(requestID, state)
	}
}

func (d *Dispatcher) cancelDetached(id string, state *requestState) {
	state.mu.Lock()
	defer state.mu.Unlock()
	if d.getRequest(id) == state && state.metadata.canceledBy == "" {
		_ = state.cancel(id)
	}
}

// Caller holds state.mu and has verified that state still owns requestID.
func (d *Dispatcher) finishLocked(requestID string, state *requestState) {
	d.mu.Lock()
	delete(d.requests, requestID)
	d.mu.Unlock()
	if state.stop != nil {
		state.stop()
	}
	if !state.detached {
		close(state.events)
	}
}

// --- agentserver.MessageHandler implementation ---

// HandleAgentAck routes ACK/NACK responses.
func (d *Dispatcher) HandleAgentAck(machineID string, ack *agentv1.Ack) {
	if ack == nil {
		return
	}
	if ack.GetOk() {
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

func (d *Dispatcher) recordFailure(requestID string, state *requestState, result string) {
	if state.kind == requestKindExec {
		d.recordExecAudit(&ExecResult{OperationID: requestID, Note: result, ExitCode: -1}, state.metadata)
	} else {
		d.recordLogAudit(&LogResult{OperationID: requestID, EndedReason: result}, state.metadata)
	}
}

// Ensure Dispatcher implements the agentserver.MessageHandler interface.
var _ agentserver.MessageHandler = (*Dispatcher)(nil)

func (d *Dispatcher) recordExecAudit(outcome *ExecResult, meta auditMetadata) {
	if d.auditSink == nil || outcome == nil {
		return
	}

	start := unixMillisOrNow(outcome.StartUnixMs)
	end := unixMillisOrNow(outcome.EndUnixMs)
	if end.Before(start) {
		end = start
	}

	rec := auditlog.ExecRecord{
		Actor:            nonEmpty(meta.actor, auditActorUnknown),
		Machine:          nonEmpty(meta.machine, "unknown"),
		Command:          meta.command,
		Args:             meta.args,
		Result:           normalizeExecResult(outcome.Note),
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

	start := unixMillisOrNow(outcome.StartUnixMs)
	end := unixMillisOrNow(outcome.EndUnixMs)
	if end.Before(start) {
		end = start
	}

	rec := auditlog.LogRecord{
		Actor:            nonEmpty(meta.actor, auditActorUnknown),
		Machine:          nonEmpty(meta.machine, "unknown"),
		Source:           nonEmpty(meta.logSource, "unknown"),
		Result:           normalizeLogResult(outcome.EndedReason),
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

func copyStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

func nonEmpty(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

func unixMillisOrNow(ms int64) time.Time {
	if ms <= 0 {
		return time.Now().UTC()
	}
	return time.UnixMilli(ms).UTC()
}

func normalizeExecResult(note string) string {
	if note == "" {
		return "ok"
	}
	return note
}

func normalizeLogResult(reason string) string {
	if reason == "" {
		return "ok"
	}
	return reason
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
		d.writeLogAudit(auditlog.LogRecord{RequestID: op.OperationID, Actor: op.Actor, Machine: op.MachineID, Source: op.Source, Result: "denied", StartTime: now, EndTime: now, RecordedAt: now})
		return
	}
	d.writeExecAudit(auditlog.ExecRecord{RequestID: op.OperationID, Actor: op.Actor, Machine: op.MachineID, Command: op.Command, Args: op.Args, Result: "denied", ExitCode: -1, StartTime: now, EndTime: now, RecordedAt: now})
}
