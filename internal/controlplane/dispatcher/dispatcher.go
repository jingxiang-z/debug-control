package dispatcher

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/google/uuid"
	"github.com/jingxiang-z/debug-control/internal/controlplane/agentserver"
	"github.com/jingxiang-z/debug-control/internal/controlplane/k8sclient"
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	apiv1 "github.com/jingxiang-z/debug-control/pkg/proto/api/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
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

type requestKind int

const (
	requestKindExec requestKind = iota
	requestKindLogs
)

type requestState struct {
	kind      requestKind
	machineID string
	events    chan Event
}

// Dispatcher routes CLI requests to connected agents and funnels agent responses back.
type Dispatcher struct {
	logger         *slog.Logger
	agentSender    AgentSender
	policyResolver PolicyResolver

	mu       sync.RWMutex
	requests map[string]*requestState
}

// Config encapsulates Dispatcher dependencies.
type Config struct {
	AgentSender    AgentSender
	PolicyResolver PolicyResolver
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
		requests:       make(map[string]*requestState),
	}
}

// DispatchExec sends an Exec request to the target agent and returns a handle for streaming responses.
func (d *Dispatcher) DispatchExec(ctx context.Context, req *apiv1.ExecCommandReq) (*StreamHandle, error) {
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

	policyRevision, err := d.resolvePolicyRevision(ctx, req.GetMachineId())
	if err != nil {
		return nil, err
	}

	state, err := d.registerRequest(requestID, req.GetMachineId(), requestKindExec)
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
				PolicyRevision: policyRevision,
			},
		},
	}

	if err := d.agentSender.SendToAgent(req.GetMachineId(), msg); err != nil {
		d.finishRequest(requestID)
		return nil, err
	}

	return &StreamHandle{
		RequestID: requestID,
		Events:    state.events,
	}, nil
}

// DispatchLogs sends a Logs request to the target agent and returns a streaming handle.
func (d *Dispatcher) DispatchLogs(ctx context.Context, req *apiv1.LogsReq) (*StreamHandle, error) {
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

	policyRevision, err := d.resolvePolicyRevision(ctx, req.GetMachineId())
	if err != nil {
		return nil, err
	}

	state, err := d.registerRequest(requestID, req.GetMachineId(), requestKindLogs)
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
			},
		},
	}

	if hasFile {
		msg.GetLogReq().Source = &agentv1.LogReq_FilePath{FilePath: req.GetFilePath()}
	} else {
		msg.GetLogReq().Source = &agentv1.LogReq_JournalUnit{JournalUnit: req.GetJournalUnit()}
	}

	if err := d.agentSender.SendToAgent(req.GetMachineId(), msg); err != nil {
		d.finishRequest(requestID)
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

// AbortRequest completes the request locally with the provided error.
func (d *Dispatcher) AbortRequest(requestID string, err error) {
	if err == nil {
		err = status.Error(codes.Canceled, "request aborted")
	}
	d.failRequest(requestID, err)
}

func (d *Dispatcher) registerRequest(requestID, machineID string, kind requestKind) (*requestState, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if _, exists := d.requests[requestID]; exists {
		return nil, status.Errorf(codes.AlreadyExists, "request %q already active", requestID)
	}

	state := &requestState{
		kind:      kind,
		machineID: machineID,
		events:    make(chan Event, 32),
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

func (d *Dispatcher) finishRequest(requestID string) {
	d.mu.Lock()
	state, ok := d.requests[requestID]
	if ok {
		delete(d.requests, requestID)
	}
	d.mu.Unlock()
	if ok {
		close(state.events)
	}
}

func (d *Dispatcher) deliverEvent(requestID string, event Event, terminal bool) {
	state := d.getRequest(requestID)
	if state == nil {
		d.logger.Debug("dropping event for unknown request", "request_id", requestID)
		return
	}

	select {
	case state.events <- event:
	default:
		// Block to apply backpressure if channel is full.
		state.events <- event
	}

	if terminal {
		d.finishRequest(requestID)
	}
}

func (d *Dispatcher) failRequest(requestID string, err error) {
	if err == nil {
		err = fmt.Errorf("request %s failed", requestID)
	}
	d.deliverEvent(requestID, Event{Err: err}, true)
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
	d.failRequest(ack.GetRequestId(), status.Errorf(codes.FailedPrecondition, "agent %s rejected request: %s", machineID, ack.GetReason()))
}

// HandleAgentCtrlError forwards control-plane level errors from the agent.
func (d *Dispatcher) HandleAgentCtrlError(machineID string, ctrlErr *commonv1.CtrlError) {
	if ctrlErr == nil {
		return
	}
	d.failRequest(ctrlErr.GetRequestId(), status.Errorf(codes.Internal, "agent %s error: %s", machineID, ctrlErr.GetMessage()))
}

// HandleExecChunk streams execution output.
func (d *Dispatcher) HandleExecChunk(machineID string, chunk *commonv1.ExecChunk) {
	if chunk == nil {
		return
	}
	d.deliverEvent(chunk.GetRequestId(), Event{ExecChunk: chunk}, false)
}

// HandleExecTrailer streams execution completion and closes the request.
func (d *Dispatcher) HandleExecTrailer(machineID string, trailer *commonv1.ExecTrailer) {
	if trailer == nil {
		return
	}
	d.deliverEvent(trailer.GetRequestId(), Event{ExecTrailer: trailer}, true)
}

// HandleLogChunk streams log data.
func (d *Dispatcher) HandleLogChunk(machineID string, chunk *commonv1.LogChunk) {
	if chunk == nil {
		return
	}
	d.deliverEvent(chunk.GetRequestId(), Event{LogChunk: chunk}, false)
}

// HandleLogTrailer streams log completion and closes the request.
func (d *Dispatcher) HandleLogTrailer(machineID string, trailer *commonv1.LogTrailer) {
	if trailer == nil {
		return
	}
	d.deliverEvent(trailer.GetRequestId(), Event{LogTrailer: trailer}, true)
}

// Ensure Dispatcher implements the agentserver.MessageHandler interface.
var _ agentserver.MessageHandler = (*Dispatcher)(nil)
