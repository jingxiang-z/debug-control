package audit

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

const (
	// Retry timing configuration
	initialRetryDelay = 1 * time.Second
	maxRetryDelay     = 5 * time.Minute

	// Batch configuration
	uploadInterval = time.Second
	batchSize      = 10
)

// Uploader periodically uploads audit records to control plane.
type Uploader struct {
	queue    *Queue
	sendFunc func(*agentv1.LinkMsg) error
	logger   interface {
		Warn(msg string, args ...any)
		Info(msg string, args ...any)
		Debug(msg string, args ...any)
	}
}

// UploaderConfig holds configuration for the uploader.
type UploaderConfig struct {
	Queue    *Queue
	SendFunc func(*agentv1.LinkMsg) error // Function to send messages to control plane
	Logger   interface {
		Warn(msg string, args ...any)
		Info(msg string, args ...any)
		Debug(msg string, args ...any)
	}
}

// NewUploader creates a new audit uploader.
func NewUploader(config UploaderConfig) (*Uploader, error) {
	if config.Queue == nil {
		return nil, fmt.Errorf("queue is required")
	}
	if config.SendFunc == nil {
		return nil, fmt.Errorf("send function is required")
	}

	return &Uploader{
		queue:    config.Queue,
		sendFunc: config.SendFunc,
		logger:   config.Logger,
	}, nil
}

// Start begins the periodic upload loop.
func (u *Uploader) Start(ctx context.Context) error {
	if u.logger != nil {
		u.logger.Info("starting audit uploader")
	}

	ticker := time.NewTicker(uploadInterval)
	defer ticker.Stop()

	// Try to upload immediately on start (clear any backlog)
	u.uploadBatch()

	for {
		select {
		case <-ctx.Done():
			if u.logger != nil {
				u.logger.Info("audit uploader stopping")
			}
			return ctx.Err()
		case <-ticker.C:
			u.uploadBatch()
		}
	}
}

// A successful send can still be lost before commit. Only AuditAck retires a record.
func (u *Uploader) uploadBatch() {
	attempted := make([]*Record, 0, batchSize)
	for _, r := range u.queue.Peek(u.queue.Size()) {
		if r.LastAttempt != 0 {
			delay := min(initialRetryDelay<<min(max(r.Attempts-1, 0), 9), maxRetryDelay)
			delay -= time.Duration(rand.Int63n(int64(delay / 10)))
			if time.Since(time.UnixMilli(r.LastAttempt)) < delay {
				continue
			}
		}
		msg := recordToMessage(r)
		if msg == nil {
			continue
		}
		attempted = append(attempted, r)
		if err := u.sendFunc(msg); err != nil {
			if u.logger != nil {
				u.logger.Warn("sending audit retry", "err", err)
			}
			break
		}
		if len(attempted) == batchSize {
			break
		}
	}
	if len(attempted) == 0 {
		return
	}
	if err := u.queue.markAttempts(attempted); err != nil && u.logger != nil {
		u.logger.Warn("saving audit retries", "err", err)
	}
}

func recordToMessage(r *Record) *agentv1.LinkMsg {
	replay := &agentv1.AuditReplay{}
	switch {
	case r.raw != nil || r.ID == "":
		return nil
	case r.Type == RecordTypeExec && r.ExecResult.GetAuditId() == r.ID:
		replay.Result = &agentv1.AuditReplay_ExecResult{ExecResult: r.ExecResult}
	case r.Type == RecordTypeLog && r.LogResult.GetAuditId() == r.ID:
		replay.Result = &agentv1.AuditReplay_LogResult{LogResult: r.LogResult}
	default:
		return nil
	}
	return &agentv1.LinkMsg{Kind: &agentv1.LinkMsg_AuditReplay{AuditReplay: replay}}
}
