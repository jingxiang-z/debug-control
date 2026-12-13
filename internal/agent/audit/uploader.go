package audit

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"time"

	agentv1 "github.com/jingxiang-z/sreplane/pkg/proto/agent/v1"
)

const (
	// Retry timing configuration
	initialRetryDelay = 1 * time.Second
	maxRetryDelay     = 5 * time.Minute
	retryMultiplier   = 2.0
	jitterFactor      = 0.1
	maxRetryAttempts  = 10

	// Batch configuration
	uploadInterval = 30 * time.Second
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
	rateLimits map[string]time.Time // Track per-record retry delays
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
		queue:      config.Queue,
		sendFunc:   config.SendFunc,
		logger:     config.Logger,
		rateLimits: make(map[string]time.Time),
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

// uploadBatch attempts to send a batch of queued audit records.
func (u *Uploader) uploadBatch() {
	// Peek at records without removing them yet
	records := u.queue.Peek(batchSize)
	if len(records) == 0 {
		return
	}

	if u.logger != nil {
		u.logger.Debug("attempting to upload audit records", "count", len(records))
	}

	successCount := 0
	retryCount := 0
	dropCount := 0

	for _, record := range records {
		// Check if this record should be rate-limited
		if !u.shouldRetry(record) {
			retryCount++
			continue
		}

		// Check if we've exceeded max attempts
		if record.Attempts >= maxRetryAttempts {
			if u.logger != nil {
				u.logger.Warn("dropping audit record after max attempts",
					"record_id", record.ID,
					"attempts", record.Attempts,
					"type", record.Type,
				)
			}
			u.removeRecord(record)
			dropCount++
			continue
		}

		// Try to send the record
		msg := u.recordToMessage(record)
		if msg == nil {
			if u.logger != nil {
				u.logger.Warn("invalid audit record, dropping", "record_id", record.ID)
			}
			u.removeRecord(record)
			dropCount++
			continue
		}

		if err := u.sendFunc(msg); err != nil {
			// Send failed, update retry metadata
			if u.logger != nil {
				u.logger.Debug("failed to send audit record",
					"record_id", record.ID,
					"attempts", record.Attempts+1,
					"err", err,
				)
			}

			// Calculate next retry time with exponential backoff
			delay := u.calculateBackoff(record.Attempts)
			u.rateLimits[record.ID] = time.Now().Add(delay)

			if err := u.queue.finishUpload(record, true); err != nil && u.logger != nil {
				u.logger.Warn("failed to persist audit retry", "record_id", record.ID, "err", err)
			}
			retryCount++
		} else {
			u.removeRecord(record)
			successCount++

			if u.logger != nil {
				u.logger.Debug("successfully sent audit record", "record_id", record.ID)
			}
		}
	}

	if u.logger != nil && (successCount > 0 || retryCount > 0 || dropCount > 0) {
		u.logger.Info("audit upload batch complete",
			"success", successCount,
			"retry", retryCount,
			"dropped", dropCount,
			"queue_size", u.queue.Size(),
		)
	}
}

func (u *Uploader) removeRecord(record *Record) {
	delete(u.rateLimits, record.ID)
	if err := u.queue.finishUpload(record, false); err != nil && u.logger != nil {
		u.logger.Warn("failed to persist audit removal", "record_id", record.ID, "err", err)
	}
}

// shouldRetry checks if a record should be retried now based on rate limiting.
func (u *Uploader) shouldRetry(record *Record) bool {
	if retryAt, exists := u.rateLimits[record.ID]; exists {
		return time.Now().After(retryAt)
	}
	return true
}

// calculateBackoff returns the delay before next retry using exponential backoff with jitter.
func (u *Uploader) calculateBackoff(attempts int) time.Duration {
	// Calculate base delay: initialDelay * multiplier^attempts
	baseDelay := float64(initialRetryDelay) * math.Pow(retryMultiplier, float64(attempts))

	// Cap at max delay
	if baseDelay > float64(maxRetryDelay) {
		baseDelay = float64(maxRetryDelay)
	}

	// Add jitter (-10% to +10%)
	jitter := (rand.Float64()*2 - 1) * jitterFactor * baseDelay
	delay := time.Duration(baseDelay + jitter)

	return delay
}

// recordToMessage converts an audit record to a LinkMsg for transmission.
func (u *Uploader) recordToMessage(record *Record) *agentv1.LinkMsg {
	if record == nil {
		return nil
	}

	switch record.Type {
	case RecordTypeExec:
		if record.ExecTrailer == nil {
			return nil
		}
		return &agentv1.LinkMsg{
			Kind: &agentv1.LinkMsg_ExecTrailer{
				ExecTrailer: record.ExecTrailer,
			},
		}
	case RecordTypeLog:
		if record.LogTrailer == nil {
			return nil
		}
		return &agentv1.LinkMsg{
			Kind: &agentv1.LinkMsg_LogTrailer{
				LogTrailer: record.LogTrailer,
			},
		}
	default:
		return nil
	}
}
