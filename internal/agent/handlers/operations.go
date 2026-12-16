package handlers

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/jingxiang-z/sreplane/internal/agent/audit"
	"github.com/jingxiang-z/sreplane/internal/agent/executor"
	"github.com/jingxiang-z/sreplane/internal/agent/logs"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

// Operations owns all work admitted on one agent session.
type Operations struct {
	executor      *executor.Executor
	fileTailer    fileTailer
	journalTailer journalTailer
	sendCh        chan<- *agentv1.LinkMsg
	logger        *slog.Logger
	queue         *audit.Queue
	mu            sync.Mutex
	active        map[string]context.CancelFunc
	wg            sync.WaitGroup
}

func New(ch chan<- *agentv1.LinkMsg, logger *slog.Logger, q *audit.Queue) *Operations {
	return &Operations{
		executor:      executor.New(logger),
		fileTailer:    logs.NewFileTailer(logger),
		journalTailer: logs.NewJournalTailer(logger),
		sendCh:        ch,
		logger:        logger,
		queue:         q,
		active:        make(map[string]context.CancelFunc),
	}
}

func (h *Operations) ack(ctx context.Context, id, reason string) error {
	msg := &agentv1.LinkMsg{Kind: &agentv1.LinkMsg_Ack{Ack: &agentv1.Ack{RequestId: id, Ok: reason == "", Reason: reason}}}
	select {
	case h.sendCh <- msg:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *Operations) start(session context.Context, id, auditID string, run func(context.Context) *agentv1.LinkMsg) error {
	h.mu.Lock()
	if _, ok := h.active[id]; ok {
		h.mu.Unlock()
		return h.ack(session, id, "DUPLICATE_REQUEST_ID")
	}
	if auditID != "" && (h.queue == nil || !h.queue.Reserve(auditID)) {
		h.mu.Unlock()
		return h.ack(session, id, "AUDIT_QUEUE_FULL")
	}
	ctx, cancel := context.WithCancel(session)
	h.active[id] = cancel
	h.mu.Unlock()
	cleanup := func() {
		cancel()
		h.mu.Lock()
		delete(h.active, id)
		h.mu.Unlock()
	}
	if err := h.ack(session, id, ""); err != nil {
		if auditID != "" {
			h.queue.Release(auditID)
		}
		cleanup()
		return err
	}
	h.wg.Go(func() {
		msg := run(ctx)
		// Keep the outcome even if the session vanished while the command was running.
		if auditID != "" {
			record := &audit.Record{ID: auditID, Type: audit.RecordTypeExec, ExecResult: msg.GetExecResult(), LogResult: msg.GetLogResult()}
			if record.LogResult != nil {
				record.Type = audit.RecordTypeLog
			}
			if err := h.queue.Enqueue(record); err != nil {
				h.logger.Error("failed to persist outcome", "audit_id", auditID, "err", err)
			}
		}
		cleanup()
		select {
		case h.sendCh <- msg:
		case <-session.Done():
		}
	})
	return nil
}

func (h *Operations) Cancel(id string) error {
	h.mu.Lock()
	cancel := h.active[id]
	h.mu.Unlock()
	if cancel == nil {
		return fmt.Errorf("operation %q is not active", id)
	}
	cancel()
	return nil
}

// Wait drains workers after the session's receive loop stops.
func (h *Operations) Wait() { h.wg.Wait() }
