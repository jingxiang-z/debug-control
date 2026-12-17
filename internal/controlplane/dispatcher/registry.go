package dispatcher

import (
	"cmp"
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jingxiang-z/sreplane/internal/controlplane/agentserver"
	"github.com/jingxiang-z/sreplane/internal/operation"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

type requestKind int

const (
	requestKindExec requestKind = iota
	requestKindLogs
)

const resultGracePeriod = 15 * time.Second

// The dispatcher lock protects only map membership. Release it before
// locking a request, then recheck ownership because IDs can be reused.
type requestState struct {
	mu       sync.Mutex // serializes delivery and closure of this request only
	kind     requestKind
	id       string
	events   chan Event
	session  agentserver.Session
	stop     func()
	detached bool
	metadata auditMetadata
}

func (d *Dispatcher) registerRequest(requestID, machineID string, kind requestKind, metadata auditMetadata) (*requestState, error) {
	if requestID == "" {
		requestID = uuid.NewString()
	}
	metadata.machine = machineID
	metadata.actor = cmp.Or(strings.TrimSpace(metadata.actor), auditActorUnknown)
	d.mu.Lock()
	defer d.mu.Unlock()

	if _, exists := d.requests[requestID]; exists {
		return nil, ErrAlreadyActive
	}

	state := &requestState{
		kind:     kind,
		id:       requestID,
		events:   make(chan Event, 32),
		metadata: metadata,
	}
	d.requests[requestID] = state
	return state, nil
}

func (d *Dispatcher) getRequest(requestID string) *requestState {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.requests[requestID]
}

// The session owns the request after dispatch, even if the HTTP client leaves.
// Allow the agent time to report a result after the operation limit.
func (d *Dispatcher) watchLocked(state *requestState, seconds uint32) {
	lifetime, release := context.WithTimeout(state.session.Context(), time.Duration(seconds)*time.Second+resultGracePeriod)
	stop := context.AfterFunc(lifetime, func() { d.abort(state, ErrInterrupted) })
	state.stop = func() {
		stop()
		release()
	}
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
	if err := state.cancel(); err != nil {
		return false, err
	}
	d.recordCancellation(state, actor)
	return true, nil
}

func (state *requestState) cancel() error {
	return state.session.Send(context.Background(), &agentv1.LinkMsg{Kind: &agentv1.LinkMsg_CancelRequest{CancelRequest: &agentv1.CancelRequest{RequestId: state.id}}})
}

// Detach stops delivery but keeps the request registered for the final audit.
// Commands run to completion. Log collection ends when the reader leaves.
func (d *Dispatcher) Detach(h *StreamHandle) {
	state := h.state
	state.mu.Lock()
	defer state.mu.Unlock()
	if d.getRequest(state.id) != state || state.detached {
		return
	}
	state.detachLocked()
	if state.kind == requestKindLogs && state.metadata.canceledBy == "" {
		_ = state.cancel()
	}
}

func (d *Dispatcher) abort(state *requestState, err error) {
	state.mu.Lock()
	defer state.mu.Unlock()
	if d.getRequest(state.id) != state {
		return
	}
	if errors.Is(err, ErrInterrupted) && state.metadata.deliveryID == "" {
		d.recordFailure(state, operation.Interrupted)
	}
	if err != nil && !state.detached {
		select {
		case state.events <- Event{Err: err}:
		default:
		}
	}
	d.finishLocked(state)
}

func (d *Dispatcher) cancelDetached(state *requestState) {
	state.mu.Lock()
	defer state.mu.Unlock()
	if d.getRequest(state.id) == state && state.metadata.canceledBy == "" {
		_ = state.cancel()
	}
}

// Caller holds state.mu and has verified that state still owns its ID.
func (d *Dispatcher) finishLocked(state *requestState) {
	d.mu.Lock()
	delete(d.requests, state.id)
	d.mu.Unlock()
	if state.stop != nil {
		state.stop()
	}
	state.detachLocked()
}

func (state *requestState) detachLocked() {
	if !state.detached {
		state.detached = true
		close(state.events)
	}
}
