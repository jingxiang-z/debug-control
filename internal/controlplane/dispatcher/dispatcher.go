package dispatcher

import (
	"context"
	"log/slog"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jingxiang-z/sreplane/internal/controlplane/agentserver"
	"github.com/jingxiang-z/sreplane/internal/controlplane/auditlog"
	agentv1 "github.com/jingxiang-z/sreplane/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/sreplane/pkg/proto/common/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
	return &Dispatcher{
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
		return nil, status.Error(codes.InvalidArgument, "machine_id is required")
	}
	if req.Command == "" {
		return nil, status.Error(codes.InvalidArgument, "command is required")
	}

	requestID := req.OperationID
	if requestID == "" {
		requestID = uuid.NewString()
	}

	actor := strings.TrimSpace(meta.Actor)
	if actor == "" {
		actor = actorFromContext(ctx)
	}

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
		Kind: &agentv1.LinkMsg_ExecReq{
			ExecReq: &agentv1.ExecReq{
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
		return nil, status.Error(codes.InvalidArgument, "machine_id is required")
	}

	hasFile := req.FilePath != ""
	hasJournal := req.JournalUnit != ""
	if !hasFile && !hasJournal {
		return nil, status.Error(codes.InvalidArgument, "either file_path or journal_unit must be specified")
	}
	if hasFile && hasJournal {
		return nil, status.Error(codes.InvalidArgument, "file_path and journal_unit are mutually exclusive")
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

	actor := strings.TrimSpace(meta.Actor)
	if actor == "" {
		actor = actorFromContext(ctx)
	}

	auditMeta := auditMetadata{
		actor:     actor,
		logSource: source,
	}

	state, err := d.registerRequest(requestID, req.MachineID, requestKindLogs, auditMeta)
	if err != nil {
		return nil, err
	}

	msg := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_LogReq{
			LogReq: &agentv1.LogReq{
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
		msg.GetLogReq().Source = &agentv1.LogReq_FilePath{FilePath: req.FilePath}
	} else {
		msg.GetLogReq().Source = &agentv1.LogReq_JournalUnit{JournalUnit: req.JournalUnit}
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
		return nil, status.Error(codes.Unavailable, "operation retired before dispatch")
	}
	state.session = session
	err = session.Send(ctx, msg)
	if err != nil {
		d.finishLocked(id, state)
		state.mu.Unlock()
		return nil, err
	}
	lifetime, release := context.WithTimeout(session.Context(), operationLifetime)
	stop := context.AfterFunc(lifetime, func() {
		d.abort(id, state, status.Error(codes.Unavailable, "agent session or operation expired"))
	})
	state.stop = func() { stop(); release() }
	state.mu.Unlock()
	return &StreamHandle{RequestID: id, Events: state.events, state: state}, nil
}

// Cancel forwards cancellation to the original session.
func (d *Dispatcher) Cancel(id string) (bool, error) { return d.CancelBy(id, "") }

// CancelBy records who requested cancellation when the agent session accepts it.
func (d *Dispatcher) CancelBy(id, actor string) (bool, error) {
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
	}
	return true, nil
}

func (state *requestState) cancel(id string) error {
	return state.session.Send(context.Background(), &agentv1.LinkMsg{Kind: &agentv1.LinkMsg_CancelReq{CancelReq: &agentv1.CancelReq{RequestId: id}}})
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

// AbortRequest retires a local stream even if its consumer has stopped reading.
// The error is best-effort when the event buffer is full.
func (d *Dispatcher) AbortRequest(requestID string, err error) {
	if err == nil {
		err = status.Error(codes.Canceled, "request aborted")
	}
	if state := d.getRequest(requestID); state != nil {
		d.abort(requestID, state, err)
	}
}

func (d *Dispatcher) abort(requestID string, state *requestState, err error) {
	state.mu.Lock()
	defer state.mu.Unlock()
	if d.getRequest(requestID) != state {
		return
	}
	if status.Code(err) == codes.Unavailable {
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
		return nil, status.Errorf(codes.AlreadyExists, "request %q already active", requestID)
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
	if event.Err != nil {
		result := "error"
		if status.Code(event.Err) == codes.FailedPrecondition {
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
func (d *Dispatcher) HandleAgentAck(machineID string, ack *commonv1.Ack) {
	if ack == nil {
		return
	}
	if ack.GetOk() {
		return
	}
	d.deliverAgentEvent(machineID, ack.GetRequestId(), Event{Err: status.Errorf(codes.FailedPrecondition, "agent %s rejected request: %s", machineID, ack.GetReason())})
}

// HandleAgentCtrlError forwards control-plane level errors from the agent.
func (d *Dispatcher) HandleAgentCtrlError(machineID string, ctrlErr *commonv1.CtrlError) {
	if ctrlErr == nil {
		return
	}
	d.deliverAgentEvent(machineID, ctrlErr.GetRequestId(), Event{Err: status.Errorf(codes.Internal, "agent %s error: %s", machineID, ctrlErr.GetMessage())})
}

// HandleExecChunk streams execution output.
func (d *Dispatcher) HandleExecChunk(machineID string, chunk *commonv1.ExecChunk) {
	if chunk == nil {
		return
	}
	d.deliverAgentEvent(machineID, chunk.GetRequestId(), Event{ExecChunk: &ExecChunk{
		OperationID: chunk.RequestId,
		Stream:      strings.ToLower(chunk.Stream.String()),
		Data:        chunk.Data,
		Seq:         chunk.Seq,
	}})
}

// HandleExecTrailer streams execution completion and closes the request.
func (d *Dispatcher) HandleExecTrailer(machineID string, trailer *commonv1.ExecTrailer) {
	if trailer == nil {
		return
	}
	d.deliverAgentEvent(machineID, trailer.GetRequestId(), Event{ExecResult: &ExecResult{
		OperationID:     trailer.RequestId,
		ExitCode:        trailer.ExitCode,
		Note:            trailer.Note,
		ResolvedPath:    trailer.ResolvedPath,
		BytesStdout:     trailer.BytesStdout,
		BytesStderr:     trailer.BytesStderr,
		Sha256StdoutHex: trailer.Sha256StdoutHex,
		Sha256StderrHex: trailer.Sha256StderrHex,
		TruncatedStdout: trailer.TruncatedStdout,
		TruncatedStderr: trailer.TruncatedStderr,
		StartUnixMs:     trailer.StartUnixMs,
		EndUnixMs:       trailer.EndUnixMs,
	}})
}

// HandleLogChunk streams log data.
func (d *Dispatcher) HandleLogChunk(machineID string, chunk *commonv1.LogChunk) {
	if chunk == nil {
		return
	}
	d.deliverAgentEvent(machineID, chunk.GetRequestId(), Event{LogChunk: &LogChunk{OperationID: chunk.RequestId, Data: chunk.Data, Seq: chunk.Seq}})
}

// HandleLogTrailer streams log completion and closes the request.
func (d *Dispatcher) HandleLogTrailer(machineID string, trailer *commonv1.LogTrailer) {
	if trailer == nil {
		return
	}
	d.deliverAgentEvent(machineID, trailer.GetRequestId(), Event{LogResult: &LogResult{
		OperationID: trailer.RequestId,
		BytesSent:   trailer.BytesSent,
		Truncated:   trailer.Truncated,
		EndedReason: trailer.EndedReason,
		StartUnixMs: trailer.StartUnixMs,
		EndUnixMs:   trailer.EndUnixMs,
	}})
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

func (d *Dispatcher) recordExecAudit(trailer *ExecResult, meta auditMetadata) {
	if d.auditSink == nil || trailer == nil {
		return
	}

	start := unixMillisOrNow(trailer.StartUnixMs)
	end := unixMillisOrNow(trailer.EndUnixMs)
	if end.Before(start) {
		end = start
	}

	rec := auditlog.ExecRecord{
		Actor:            nonEmpty(meta.actor, auditActorUnknown),
		Machine:          nonEmpty(meta.machine, "unknown"),
		Command:          meta.command,
		Args:             meta.args,
		Result:           normalizeExecResult(trailer.Note),
		ExitCode:         trailer.ExitCode,
		BytesTransferred: clampUintToInt(trailer.BytesStdout + trailer.BytesStderr),
		StartTime:        start,
		EndTime:          end,
		RecordedAt:       time.Now().UTC(),
		RequestID:        trailer.OperationID,
	}

	if meta.canceledBy != "" {
		rec.CancellationActor = meta.canceledBy
		rec.OriginalActor = meta.actor
		rec.TimeToKillMs = int(time.Since(meta.canceledAt).Milliseconds())
	}
	d.writeExecAudit(rec)
}

func (d *Dispatcher) recordLogAudit(trailer *LogResult, meta auditMetadata) {
	if d.auditSink == nil || trailer == nil {
		return
	}

	start := unixMillisOrNow(trailer.StartUnixMs)
	end := unixMillisOrNow(trailer.EndUnixMs)
	if end.Before(start) {
		end = start
	}

	rec := auditlog.LogRecord{
		Actor:            nonEmpty(meta.actor, auditActorUnknown),
		Machine:          nonEmpty(meta.machine, "unknown"),
		Source:           nonEmpty(meta.logSource, "unknown"),
		Result:           normalizeLogResult(trailer.EndedReason),
		BytesTransferred: clampUintToInt(trailer.BytesSent),
		StartTime:        start,
		EndTime:          end,
		RecordedAt:       time.Now().UTC(),
		RequestID:        trailer.OperationID,
	}

	if meta.canceledBy != "" {
		rec.CancellationActor = meta.canceledBy
		rec.OriginalActor = meta.actor
		rec.TimeToKillMs = int(time.Since(meta.canceledAt).Milliseconds())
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

func actorFromContext(ctx context.Context) string {
	if ctx == nil {
		return auditActorUnknown
	}
	if actor, ok := ctx.Value(actorContextKey{}).(string); ok && actor != "" {
		return actor
	}
	return auditActorUnknown
}

type actorContextKey struct{}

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
