package dispatcher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"

	"github.com/jingxiang-z/sreplane/internal/controlplane/agentserver"
	"github.com/jingxiang-z/sreplane/internal/operation"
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

// DispatchExec sends an Exec request to the target agent and returns a handle for streaming responses.
func (d *Dispatcher) DispatchExec(ctx context.Context, req *ExecRequest, meta DispatchMetadata) (*StreamHandle, error) {
	if req.MachineID == "" {
		return nil, fmt.Errorf("%w: machine_id is required", ErrInvalidOperation)
	}
	if !operation.ValidCommand(req.Command) {
		return nil, fmt.Errorf("%w: command is required", ErrInvalidOperation)
	}

	auditMeta := auditMetadata{
		actor:   meta.Actor,
		command: req.Command,
		args:    slices.Clone(req.Args),
	}

	state, err := d.registerRequest(req.OperationID, req.MachineID, requestKindExec, auditMeta)
	if err != nil {
		return nil, err
	}

	exec := &agentv1.ExecRequest{
		RequestId:      state.id,
		MachineId:      req.MachineID,
		Command:        req.Command,
		Args:           state.metadata.args,
		TimeoutSec:     operation.DurationSeconds(req.TimeoutSec),
		MaxOutputBytes: operation.OutputBytes(req.MaxOutputBytes),
		Actor:          state.metadata.actor,
	}

	return d.send(ctx, state, exec.TimeoutSec, &agentv1.LinkMsg{Kind: &agentv1.LinkMsg_ExecRequest{ExecRequest: exec}})
}

// DispatchLogs sends a Logs request to the target agent and returns a streaming handle.
func (d *Dispatcher) DispatchLogs(ctx context.Context, req *LogRequest, meta DispatchMetadata) (*StreamHandle, error) {
	if req.MachineID == "" {
		return nil, fmt.Errorf("%w: machine_id is required", ErrInvalidOperation)
	}

	source, err := operation.LogSource(req.FilePath, req.JournalUnit, req.SinceUnixMs != 0)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidOperation, err)
	}

	auditMeta := auditMetadata{
		actor:     meta.Actor,
		logSource: source,
	}

	state, err := d.registerRequest(req.OperationID, req.MachineID, requestKindLogs, auditMeta)
	if err != nil {
		return nil, err
	}

	logs := &agentv1.LogRequest{
		RequestId:          state.id,
		MachineId:          req.MachineID,
		TailLines:          min(req.TailLines, operation.MaxTailLines),
		SinceUnixMs:        req.SinceUnixMs,
		Follow:             req.Follow,
		MaxDurationS:       operation.DurationSeconds(req.MaxDurationS),
		MaxBytes:           operation.OutputBytes(req.MaxBytes),
		MaxRateBytesPerSec: operation.MaxLogBytesPerSecond,
		Actor:              state.metadata.actor,
	}

	if req.FilePath != "" {
		logs.Source = &agentv1.LogRequest_FilePath{FilePath: req.FilePath}
	} else {
		logs.Source = &agentv1.LogRequest_JournalUnit{JournalUnit: req.JournalUnit}
	}

	return d.send(ctx, state, logs.MaxDurationS, &agentv1.LinkMsg{Kind: &agentv1.LinkMsg_LogRequest{LogRequest: logs}})
}

func (d *Dispatcher) send(ctx context.Context, state *requestState, seconds uint32, msg *agentv1.LinkMsg) (*StreamHandle, error) {
	session, err := d.agentSender.Session(state.metadata.machine)
	if err != nil {
		d.abort(state, nil)
		return nil, err
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if d.getRequest(state.id) != state {
		return nil, ErrInterrupted
	}
	state.session = session
	if d.delivery != nil {
		if err := d.prepareAudit(ctx, state, msg); err != nil {
			d.finishLocked(state)
			return nil, fmt.Errorf("%w: %w", ErrAuditUnavailable, err)
		}
	}
	if err := session.Send(ctx, msg); err != nil {
		if d.delivery != nil {
			d.discardAudit(state.id, state.metadata.deliveryID)
		}
		d.finishLocked(state)
		return nil, err
	}
	d.watchLocked(state, seconds)
	return &StreamHandle{RequestID: state.id, Events: state.events, state: state}, nil
}
