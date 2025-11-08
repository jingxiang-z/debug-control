package logs

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/coreos/go-systemd/v22/sdjournal"
	aglimiter "github.com/jingxiang-z/debug-control/internal/agent/limiter"
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
)

// JournalTailer streams logs from journald.
type JournalTailer struct {
	logger *slog.Logger
}

// NewJournalTailer creates a new journal tailer.
func NewJournalTailer(logger *slog.Logger) *JournalTailer {
	return &JournalTailer{
		logger: logger,
	}
}

// TailJournal streams logs from journald.
func (j *JournalTailer) TailJournal(
	ctx context.Context,
	req *agentv1.LogReq,
	chunkSender func(*commonv1.LogChunk),
) (*LogResult, error) {
	startTime := time.Now()
	unit := req.GetJournalUnit()

	j.logger.Info("starting journal tail",
		"request_id", req.GetRequestId(),
		"unit", unit,
		"follow", req.GetFollow(),
		"tail_lines", req.GetTailLines(),
	)

	// 1. Open journal
	journal, err := sdjournal.NewJournal()
	if err != nil {
		j.logger.Error("failed to open journal",
			"request_id", req.GetRequestId(),
			"err", err,
		)
		return &LogResult{
			RequestID:   req.GetRequestId(),
			PolicyRev:   req.GetPolicyRevision(),
			EndedReason: "error",
			StartUnixMs: startTime.UnixMilli(),
			EndUnixMs:   time.Now().UnixMilli(),
		}, fmt.Errorf("failed to open journal: %w", err)
	}
	defer journal.Close()

	// 2. Add match filter for the unit
	// Try both system and user unit patterns
	if err := journal.AddMatch("_SYSTEMD_UNIT=" + unit); err != nil {
		j.logger.Error("failed to add unit match",
			"request_id", req.GetRequestId(),
			"unit", unit,
			"err", err,
		)
		return &LogResult{
			RequestID:   req.GetRequestId(),
			PolicyRev:   req.GetPolicyRevision(),
			EndedReason: "error",
			StartUnixMs: startTime.UnixMilli(),
			EndUnixMs:   time.Now().UnixMilli(),
		}, fmt.Errorf("failed to add unit match: %w", err)
	}

	// 3. Position journal based on request parameters
	if err := j.seekJournal(journal, req); err != nil {
		j.logger.Error("failed to seek journal",
			"request_id", req.GetRequestId(),
			"err", err,
		)
		return &LogResult{
			RequestID:   req.GetRequestId(),
			PolicyRev:   req.GetPolicyRevision(),
			EndedReason: "error",
			StartUnixMs: startTime.UnixMilli(),
			EndUnixMs:   time.Now().UnixMilli(),
		}, fmt.Errorf("failed to seek journal: %w", err)
	}

	// 4. Create limiters
	sizeLimiter := aglimiter.NewSizeLimiter(req.GetMaxBytes())
	timeoutWatcher := NewTimeoutWatcher(req.GetMaxDurationS())
	rateLimiter := aglimiter.NewRateLimiter(req.GetMaxRateBytesPerSec())

	// 5. Stream loop
	var seq uint64
	endedReason := "eof"
	follow := req.GetFollow()

	// Set up timeout for Wait() calls in follow mode
	waitDuration := 100 * time.Millisecond

loop:
	for {
		// Check exit conditions
		select {
		case <-ctx.Done():
			endedReason = "canceled"
			break loop
		default:
		}

		if sizeLimiter.Exceeded() {
			endedReason = "cap_hit"
			break loop
		}

		if timeoutWatcher.Exceeded() {
			endedReason = "timeout"
			break loop
		}

		// Try to advance to next entry
		n, err := journal.Next()
		if err != nil {
			j.logger.Error("journal next failed",
				"request_id", req.GetRequestId(),
				"err", err,
			)
			endedReason = "error"
			break loop
		}

		if n == 0 {
			// No more entries
			if !follow {
				endedReason = "eof"
				break loop
			}

			// Follow mode: wait for new entries
			status := journal.Wait(waitDuration)
			if status == sdjournal.SD_JOURNAL_APPEND || status == sdjournal.SD_JOURNAL_INVALIDATE {
				// New entries available, continue loop
				continue
			}
			// Timeout or other status, check conditions and continue
			continue
		}

		// Read the journal entry
		entry, err := journal.GetEntry()
		if err != nil {
			j.logger.Warn("failed to read entry",
				"request_id", req.GetRequestId(),
				"err", err,
			)
			continue
		}

		// Extract message from entry
		message, ok := entry.Fields["MESSAGE"]
		if !ok || message == "" {
			// No message field, skip this entry
			continue
		}

		// Add newline to message (journal entries don't include trailing newline)
		messageData := message + "\n"

		// Send the message as a chunk
		if err := j.sendMessage(ctx, req, messageData, &seq, sizeLimiter, rateLimiter, chunkSender); err != nil {
			if err == errSizeLimitExceeded {
				endedReason = "cap_hit"
				break loop
			}
			// Context cancelled
			endedReason = "canceled"
			break loop
		}
	}

	// 6. Build result
	result := &LogResult{
		RequestID:   req.GetRequestId(),
		PolicyRev:   req.GetPolicyRevision(),
		BytesSent:   sizeLimiter.BytesSent(),
		Truncated:   sizeLimiter.Truncated(),
		EndedReason: endedReason,
		StartUnixMs: startTime.UnixMilli(),
		EndUnixMs:   time.Now().UnixMilli(),
	}

	j.logger.Info("journal tail completed",
		"request_id", req.GetRequestId(),
		"bytes_sent", result.BytesSent,
		"ended_reason", result.EndedReason,
		"truncated", result.Truncated,
	)

	return result, nil
}

// seekJournal positions the journal based on request parameters.
func (j *JournalTailer) seekJournal(journal *sdjournal.Journal, req *agentv1.LogReq) error {
	// Priority: since_unix_ms > tail_lines > default (head)

	if req.GetSinceUnixMs() > 0 {
		// Seek to timestamp (convert milliseconds to microseconds)
		sinceUsec := uint64(req.GetSinceUnixMs() * 1000)
		if err := journal.SeekRealtimeUsec(sinceUsec); err != nil {
			return fmt.Errorf("seek to timestamp failed: %w", err)
		}
		j.logger.Debug("seeked journal to timestamp",
			"request_id", req.GetRequestId(),
			"since_unix_ms", req.GetSinceUnixMs(),
		)
		return nil
	}

	if req.GetTailLines() > 0 {
		// Seek to last N lines
		return j.seekToTailLines(journal, req.GetTailLines(), req.GetRequestId())
	}

	// Default: start from beginning
	if err := journal.SeekHead(); err != nil {
		return fmt.Errorf("seek to head failed: %w", err)
	}

	return nil
}

// seekToTailLines positions journal to show the last N entries.
func (j *JournalTailer) seekToTailLines(journal *sdjournal.Journal, n uint32, requestID string) error {
	if n == 0 {
		return journal.SeekHead()
	}

	// Go to end
	if err := journal.SeekTail(); err != nil {
		return fmt.Errorf("seek to tail failed: %w", err)
	}

	// Move backward n entries
	count := uint32(0)
	for count < n {
		m, err := journal.Previous()
		if err != nil {
			return fmt.Errorf("previous failed: %w", err)
		}
		if m == 0 {
			// Reached beginning of journal
			j.logger.Debug("reached beginning of journal while seeking tail",
				"request_id", requestID,
				"requested", n,
				"actual", count,
			)
			break
		}
		count++
	}

	// Position is now at the N-th entry from the end
	// We need to move forward once so Next() will read the first entry we want
	if count > 0 {
		if _, err := journal.Next(); err != nil {
			return fmt.Errorf("repositioning after tail seek failed: %w", err)
		}
	}

	j.logger.Debug("seeked journal to tail",
		"request_id", requestID,
		"tail_lines", n,
		"entries_back", count,
	)

	return nil
}

// sendMessage sends a journal message as a chunk, applying size limits.
func (j *JournalTailer) sendMessage(
	ctx context.Context,
	req *agentv1.LogReq,
	message string,
	seq *uint64,
	sizeLimiter *aglimiter.SizeLimiter,
	rateLimiter *aglimiter.RateLimiter,
	chunkSender func(*commonv1.LogChunk),
) error {
	data := []byte(message)

	// Check size limit
	if sizeLimiter.Exceeded() {
		return errSizeLimitExceeded
	}

	// Apply size limit (may truncate)
	actualSize, _ := sizeLimiter.Consume(len(data))
	if actualSize < len(data) {
		data = data[:actualSize]
	}

	if len(data) == 0 {
		return errSizeLimitExceeded
	}

	if rateLimiter != nil {
		if err := rateLimiter.Wait(ctx, len(data)); err != nil {
			return err
		}
	}

	// Send chunk
	chunk := &commonv1.LogChunk{
		RequestId: req.GetRequestId(),
		Data:      data,
		Seq:       *seq,
	}
	chunkSender(chunk)
	*seq++

	// Check if we hit the limit after sending
	if sizeLimiter.Exceeded() {
		return errSizeLimitExceeded
	}

	return nil
}
