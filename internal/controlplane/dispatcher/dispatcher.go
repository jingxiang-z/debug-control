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
	"github.com/jingxiang-z/sreplane/internal/controlplane/k8sclient"
	agentv1 "github.com/jingxiang-z/sreplane/pkg/proto/agent/v1"
	apiv1 "github.com/jingxiang-z/sreplane/pkg/proto/api/v1"
	commonv1 "github.com/jingxiang-z/sreplane/pkg/proto/common/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// AgentSender is implemented by types that can send messages to connected agents.
type AgentSender interface {
	SendToAgent(machine string, msg *agentv1.LinkMsg) error
}

// PolicyResolver fetches policies associated with machines.
type PolicyResolver interface {
	PolicyForMachine(ctx context.Context, machineID string) (*k8sclient.Policy, error)
}

// AuditSink persists completed request metadata.
type AuditSink interface {
	RecordExec(ctx context.Context, rec auditlog.ExecRecord) error
	RecordLog(ctx context.Context, rec auditlog.LogRecord) error
}

// Event represents a response emitted by an agent for a specific request.
type Event struct {
	ExecChunk   *commonv1.ExecChunk
	ExecTrailer *commonv1.ExecTrailer
	LogChunk    *commonv1.LogChunk
	LogTrailer  *commonv1.LogTrailer
	Err         error
}

// StreamHandle exposes the request ID and event channel for a dispatched request.
type StreamHandle struct {
	RequestID string
	Events    <-chan Event
}

// DispatchMetadata carries pre-authorized identity and policy context.
type DispatchMetadata struct {
	Actor          string
	ActorRole      string
	PolicyRevision string
}

type requestKind int

const (
	requestKindExec requestKind = iota
	requestKindLogs
)

const (
	auditActorUnknown = "unknown"
	auditWriteTimeout = 5 * time.Second
)

type requestState struct {
	mu        sync.Mutex // serializes delivery and closure of this request only
	abortOnce sync.Once
	aborted   chan struct{}
	kind      requestKind
	machineID string
	events    chan Event
	metadata  auditMetadata
}

type auditMetadata struct {
	machine        string
	actor          string
	command        string
	args           []string
	logSource      string
	policyRevision string
}

func (m auditMetadata) clone() auditMetadata {
	clone := m
	if m.args != nil {
		clone.args = append([]string(nil), m.args...)
	}
	return clone
}

// Dispatcher routes CLI requests to connected agents and funnels agent responses back.
type Dispatcher struct {
	logger         *slog.Logger
	agentSender    AgentSender
	policyResolver PolicyResolver
	auditSink      AuditSink

	mu       sync.RWMutex
	requests map[string]*requestState
}

// Config encapsulates Dispatcher dependencies.
type Config struct {
	AgentSender    AgentSender
	PolicyResolver PolicyResolver
	AuditSink      AuditSink
	Logger         *slog.Logger
}

// New creates a Dispatcher wired to the provided dependencies (typically agentserver.Server).
func New(cfg Config) *Dispatcher {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Dispatcher{
		logger:         logger.With("component", "dispatcher"),
		agentSender:    cfg.AgentSender,
		policyResolver: cfg.PolicyResolver,
		auditSink:      cfg.AuditSink,
		requests:       make(map[string]*requestState),
	}
}

// DispatchExec sends an Exec request to the target agent and returns a handle for streaming responses.
func (d *Dispatcher) DispatchExec(ctx context.Context, req *apiv1.ExecCommandReq, meta DispatchMetadata) (*StreamHandle, error) {
	if req.GetMachineId() == "" {
		return nil, status.Error(codes.InvalidArgument, "machine_id is required")
	}
	if req.GetCommand() == "" {
		return nil, status.Error(codes.InvalidArgument, "command is required")
	}

	requestID := req.GetRequestId()
	if requestID == "" {
		requestID = uuid.NewString()
	}

	policyRevision := strings.TrimSpace(meta.PolicyRevision)
	if policyRevision == "" {
		var err error
		policyRevision, err = d.resolvePolicyRevision(ctx, req.GetMachineId())
		if err != nil {
			return nil, err
		}
	}

	actor := strings.TrimSpace(meta.Actor)
	if actor == "" {
		actor = actorFromContext(ctx)
	}
	actorRole := strings.TrimSpace(meta.ActorRole)

	auditMeta := auditMetadata{
		actor:          actor,
		command:        req.GetCommand(),
		args:           copyStrings(req.GetArgs()),
		policyRevision: policyRevision,
	}

	state, err := d.registerRequest(requestID, req.GetMachineId(), requestKindExec, auditMeta)
	if err != nil {
		return nil, err
	}

	msg := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_ExecReq{
			ExecReq: &agentv1.ExecReq{
				RequestId:      requestID,
				MachineId:      req.GetMachineId(),
				Command:        req.GetCommand(),
				Args:           req.GetArgs(),
				TimeoutSec:     req.GetTimeoutSec(),
				MaxOutputBytes: req.GetMaxOutputBytes(),
				Actor:          actor,
				ActorRole:      actorRole,
				PolicyRevision: policyRevision,
			},
		},
	}

	if err := d.agentSender.SendToAgent(req.GetMachineId(), msg); err != nil {
		d.abort(requestID, state, nil)
		return nil, err
	}

	return &StreamHandle{
		RequestID: requestID,
		Events:    state.events,
	}, nil
}

// DispatchLogs sends a Logs request to the target agent and returns a streaming handle.
func (d *Dispatcher) DispatchLogs(ctx context.Context, req *apiv1.LogsReq, meta DispatchMetadata) (*StreamHandle, error) {
	if req.GetMachineId() == "" {
		return nil, status.Error(codes.InvalidArgument, "machine_id is required")
	}

	hasFile := req.GetFilePath() != ""
	hasJournal := req.GetJournalUnit() != ""
	if !hasFile && !hasJournal {
		return nil, status.Error(codes.InvalidArgument, "either file_path or journal_unit must be specified")
	}
	if hasFile && hasJournal {
		return nil, status.Error(codes.InvalidArgument, "file_path and journal_unit are mutually exclusive")
	}

	requestID := req.GetRequestId()
	if requestID == "" {
		requestID = uuid.NewString()
	}

	policyRevision := strings.TrimSpace(meta.PolicyRevision)
	if policyRevision == "" {
		var err error
		policyRevision, err = d.resolvePolicyRevision(ctx, req.GetMachineId())
		if err != nil {
			return nil, err
		}
	}

	source := ""
	if hasFile {
		source = "file:" + req.GetFilePath()
	} else {
		source = "journal:" + req.GetJournalUnit()
	}

	actor := strings.TrimSpace(meta.Actor)
	if actor == "" {
		actor = actorFromContext(ctx)
	}
	actorRole := strings.TrimSpace(meta.ActorRole)

	auditMeta := auditMetadata{
		actor:          actor,
		logSource:      source,
		policyRevision: policyRevision,
	}

	state, err := d.registerRequest(requestID, req.GetMachineId(), requestKindLogs, auditMeta)
	if err != nil {
		return nil, err
	}

	msg := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_LogReq{
			LogReq: &agentv1.LogReq{
				RequestId:      requestID,
				MachineId:      req.GetMachineId(),
				TailLines:      req.GetTailLines(),
				SinceUnixMs:    req.GetSinceUnixMs(),
				Follow:         req.GetFollow(),
				MaxDurationS:   req.GetMaxDurationS(),
				MaxBytes:       req.GetMaxBytes(),
				PolicyRevision: policyRevision,
				Actor:          actor,
				ActorRole:      actorRole,
			},
		},
	}

	if hasFile {
		msg.GetLogReq().Source = &agentv1.LogReq_FilePath{FilePath: req.GetFilePath()}
	} else {
		msg.GetLogReq().Source = &agentv1.LogReq_JournalUnit{JournalUnit: req.GetJournalUnit()}
	}

	if err := d.agentSender.SendToAgent(req.GetMachineId(), msg); err != nil {
		d.abort(requestID, state, nil)
		return nil, err
	}

	return &StreamHandle{
		RequestID: requestID,
		Events:    state.events,
	}, nil
}

// Cancel relays a cancellation request to the agent handling the requestID.
func (d *Dispatcher) Cancel(requestID string) (bool, error) {
	state := d.getRequest(requestID)
	if state == nil {
		return false, nil
	}

	msg := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_CancelReq{
			CancelReq: &agentv1.CancelReq{
				RequestId: requestID,
			},
		},
	}

	if err := d.agentSender.SendToAgent(state.machineID, msg); err != nil {
		return false, err
	}
	return true, nil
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
	// Wake a blocked sender before waiting for the lock it holds.
	state.abortOnce.Do(func() { close(state.aborted) })
	state.mu.Lock()
	defer state.mu.Unlock()
	if d.getRequest(requestID) != state {
		return
	}
	if err != nil {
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
		aborted:   make(chan struct{}),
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

func (d *Dispatcher) resolvePolicyRevision(ctx context.Context, machineID string) (string, error) {
	if d.policyResolver == nil {
		return "", nil
	}
	policy, err := d.policyResolver.PolicyForMachine(ctx, machineID)
	if err != nil {
		d.logger.Error("failed to resolve policy for machine", "machine", machineID, "error", err)
		return "", status.Errorf(codes.FailedPrecondition, "failed to resolve policy for machine %s: %v", machineID, err)
	}
	return policy.Spec.Revision, nil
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
		(state.kind != requestKindExec && (event.ExecChunk != nil || event.ExecTrailer != nil)) ||
		(state.kind != requestKindLogs && (event.LogChunk != nil || event.LogTrailer != nil)) {
		d.logger.Warn("dropping mismatched agent response", "request_id", requestID, "machine", machineID)
		return
	}
	d.deliverEvent(requestID, state, &event)
}

func (d *Dispatcher) deliverEvent(requestID string, state *requestState, event *Event) {
	state.mu.Lock()
	defer state.mu.Unlock()
	// A concurrent completion may have retired this request and reused its ID.
	if d.getRequest(requestID) != state {
		return
	}
	if event.ExecTrailer != nil {
		d.recordExecAudit(event.ExecTrailer, state.metadata.clone())
	}
	if event.LogTrailer != nil {
		d.recordLogAudit(event.LogTrailer, state.metadata.clone())
	}
	select {
	case <-state.aborted:
		return
	case state.events <- *event:
	}
	if event.Err != nil || event.ExecTrailer != nil || event.LogTrailer != nil {
		d.finishLocked(requestID, state)
	}
}

// Caller holds state.mu and has verified that state still owns requestID.
func (d *Dispatcher) finishLocked(requestID string, state *requestState) {
	d.mu.Lock()
	delete(d.requests, requestID)
	d.mu.Unlock()
	close(state.events)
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
	d.deliverAgentEvent(machineID, chunk.GetRequestId(), Event{ExecChunk: chunk})
}

// HandleExecTrailer streams execution completion and closes the request.
func (d *Dispatcher) HandleExecTrailer(machineID string, trailer *commonv1.ExecTrailer) {
	if trailer == nil {
		return
	}
	d.deliverAgentEvent(machineID, trailer.GetRequestId(), Event{ExecTrailer: trailer})
}

// HandleLogChunk streams log data.
func (d *Dispatcher) HandleLogChunk(machineID string, chunk *commonv1.LogChunk) {
	if chunk == nil {
		return
	}
	d.deliverAgentEvent(machineID, chunk.GetRequestId(), Event{LogChunk: chunk})
}

// HandleLogTrailer streams log completion and closes the request.
func (d *Dispatcher) HandleLogTrailer(machineID string, trailer *commonv1.LogTrailer) {
	if trailer == nil {
		return
	}
	d.deliverAgentEvent(machineID, trailer.GetRequestId(), Event{LogTrailer: trailer})
}

// Ensure Dispatcher implements the agentserver.MessageHandler interface.
var _ agentserver.MessageHandler = (*Dispatcher)(nil)

func (d *Dispatcher) recordExecAudit(trailer *commonv1.ExecTrailer, meta auditMetadata) {
	if d.auditSink == nil || trailer == nil {
		return
	}

	policyRev := firstNonEmpty(trailer.GetPolicyRev(), meta.policyRevision)
	if policyRev == "" {
		policyRev = "unknown"
	}

	start := unixMillisOrNow(trailer.GetStartUnixMs())
	end := unixMillisOrNow(trailer.GetEndUnixMs())
	if end.Before(start) {
		end = start
	}

	rec := auditlog.ExecRecord{
		Actor:            nonEmpty(meta.actor, auditActorUnknown),
		Machine:          nonEmpty(meta.machine, "unknown"),
		Command:          meta.command,
		Args:             meta.args,
		PolicyRevision:   policyRev,
		Result:           normalizeExecResult(trailer.GetNote()),
		ExitCode:         trailer.GetExitCode(),
		BytesTransferred: clampUintToInt(trailer.GetBytesStdout() + trailer.GetBytesStderr()),
		StartTime:        start,
		EndTime:          end,
		RecordedAt:       time.Now().UTC(),
		RequestID:        trailer.GetRequestId(),
	}

	d.writeExecAudit(rec)
}

func (d *Dispatcher) recordLogAudit(trailer *commonv1.LogTrailer, meta auditMetadata) {
	if d.auditSink == nil || trailer == nil {
		return
	}

	policyRev := firstNonEmpty(trailer.GetPolicyRev(), meta.policyRevision)
	if policyRev == "" {
		policyRev = "unknown"
	}

	start := unixMillisOrNow(trailer.GetStartUnixMs())
	end := unixMillisOrNow(trailer.GetEndUnixMs())
	if end.Before(start) {
		end = start
	}

	rec := auditlog.LogRecord{
		Actor:            nonEmpty(meta.actor, auditActorUnknown),
		Machine:          nonEmpty(meta.machine, "unknown"),
		Source:           nonEmpty(meta.logSource, "unknown"),
		PolicyRevision:   policyRev,
		Result:           normalizeLogResult(trailer.GetEndedReason()),
		BytesTransferred: clampUintToInt(trailer.GetBytesSent()),
		StartTime:        start,
		EndTime:          end,
		RecordedAt:       time.Now().UTC(),
		RequestID:        trailer.GetRequestId(),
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

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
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
