package logs

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/jingxiang-z/debug-control/internal/agent/policy"
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
)

// FileTailer streams log data from files.
type FileTailer struct {
	logger      *slog.Logger
	policyCache *policy.Cache
}

// NewFileTailer creates a new file tailer.
func NewFileTailer(policyCache *policy.Cache, logger *slog.Logger) *FileTailer {
	return &FileTailer{
		logger:      logger,
		policyCache: policyCache,
	}
}

// LogResult contains the result of log streaming.
type LogResult struct {
	RequestID   string
	PolicyRev   string
	BytesSent   uint64
	Truncated   bool
	EndedReason string
	StartUnixMs int64
	EndUnixMs   int64
}

// TailFile streams logs from a file.
func (t *FileTailer) TailFile(
	ctx context.Context,
	req *agentv1.LogReq,
	chunkSender func(*commonv1.LogChunk),
) (*LogResult, error) {
	startTime := time.Now()
	filePath := req.GetFilePath()

	t.logger.Info("starting file tail",
		"request_id", req.GetRequestId(),
		"file_path", filePath,
		"follow", req.GetFollow(),
		"tail_lines", req.GetTailLines(),
	)

	// 1. Policy validation
	currentPolicy, err := t.policyCache.Get()
	if err != nil {
		t.logger.Error("failed to get policy",
			"request_id", req.GetRequestId(),
			"err", err,
		)
		return &LogResult{
			RequestID:   req.GetRequestId(),
			PolicyRev:   t.policyCache.GetRevision(),
			EndedReason: "error",
			StartUnixMs: startTime.UnixMilli(),
			EndUnixMs:   time.Now().UnixMilli(),
		}, fmt.Errorf("failed to get policy: %w", err)
	}

	resolvedPath, err := policy.ValidateLogPath(currentPolicy, filePath)
	if err != nil {
		t.logger.Warn("log path denied by policy",
			"request_id", req.GetRequestId(),
			"file_path", filePath,
			"err", err,
		)
		return &LogResult{
			RequestID:   req.GetRequestId(),
			PolicyRev:   t.policyCache.GetRevision(),
			EndedReason: "denied",
			StartUnixMs: startTime.UnixMilli(),
			EndUnixMs:   time.Now().UnixMilli(),
		}, fmt.Errorf("policy denied: %w", err)
	}

	// 2. Create limiters
	sizeLimiter := NewSizeLimiter(req.GetMaxBytes())
	timeoutWatcher := NewTimeoutWatcher(req.GetMaxDurationS())

	// 3. Open file
	file, err := os.Open(resolvedPath)
	if err != nil {
		t.logger.Error("failed to open file",
			"request_id", req.GetRequestId(),
			"file_path", resolvedPath,
			"err", err,
		)
		return &LogResult{
			RequestID:   req.GetRequestId(),
			PolicyRev:   t.policyCache.GetRevision(),
			EndedReason: "error",
			StartUnixMs: startTime.UnixMilli(),
			EndUnixMs:   time.Now().UnixMilli(),
		}, fmt.Errorf("failed to open file: %w", err)
	}
	defer file.Close()

	// 4. Handle tail_lines if specified
	var seq uint64
	endedReason := "eof"

	if req.GetTailLines() > 0 && !req.GetFollow() {
		// Read last N lines without follow
		lines, err := t.readLastNLines(file, int(req.GetTailLines()))
		if err != nil && err != io.EOF {
			t.logger.Error("failed to read last N lines",
				"request_id", req.GetRequestId(),
				"err", err,
			)
			return &LogResult{
				RequestID:   req.GetRequestId(),
				PolicyRev:   t.policyCache.GetRevision(),
				EndedReason: "error",
				StartUnixMs: startTime.UnixMilli(),
				EndUnixMs:   time.Now().UnixMilli(),
			}, err
		}

		// Send the lines
		for _, line := range lines {
			if err := t.sendLine(ctx, req, line+"\n", &seq, sizeLimiter, chunkSender); err != nil {
				if err == errSizeLimitExceeded {
					endedReason = "cap_hit"
				} else {
					endedReason = "canceled"
				}
				break
			}
			if timeoutWatcher.Exceeded() {
				endedReason = "timeout"
				break
			}
		}
	} else {
		// Regular streaming or follow mode
		if req.GetFollow() && req.GetTailLines() > 0 {
			// Seek to end first, then read last N lines
			lines, err := t.readLastNLines(file, int(req.GetTailLines()))
			if err != nil && err != io.EOF {
				t.logger.Error("failed to read last N lines before follow",
					"request_id", req.GetRequestId(),
					"err", err,
				)
			} else {
				// Send initial lines
				for _, line := range lines {
					if err := t.sendLine(ctx, req, line+"\n", &seq, sizeLimiter, chunkSender); err != nil {
						if err == errSizeLimitExceeded {
							endedReason = "cap_hit"
							goto done
						}
					}
				}
			}
			// Seek to end for follow mode
			file.Seek(0, io.SeekEnd)
		} else if req.GetFollow() {
			// Follow from end
			file.Seek(0, io.SeekEnd)
		}
		// else: read from current position (beginning)

		// Stream the file
		endedReason = t.streamFile(ctx, req, file, &seq, sizeLimiter, timeoutWatcher, chunkSender)
	}

done:
	// Build result
	result := &LogResult{
		RequestID:   req.GetRequestId(),
		PolicyRev:   t.policyCache.GetRevision(),
		BytesSent:   sizeLimiter.BytesSent(),
		Truncated:   sizeLimiter.Truncated(),
		EndedReason: endedReason,
		StartUnixMs: startTime.UnixMilli(),
		EndUnixMs:   time.Now().UnixMilli(),
	}

	t.logger.Info("file tail completed",
		"request_id", req.GetRequestId(),
		"bytes_sent", result.BytesSent,
		"ended_reason", result.EndedReason,
		"truncated", result.Truncated,
	)

	return result, nil
}

// streamFile reads and streams file contents, optionally following for new data
func (t *FileTailer) streamFile(
	ctx context.Context,
	req *agentv1.LogReq,
	file *os.File,
	seq *uint64,
	sizeLimiter *SizeLimiter,
	timeoutWatcher *TimeoutWatcher,
	chunkSender func(*commonv1.LogChunk),
) string {
	scanner := bufio.NewScanner(file)
	sinceTime := time.UnixMilli(req.GetSinceUnixMs())

	// Read existing content
	for scanner.Scan() {
		select {
		case <-ctx.Done():
			return "canceled"
		default:
		}

		line := scanner.Text()

		// Filter by since if specified
		if req.GetSinceUnixMs() > 0 {
			// Simple heuristic: skip old lines
			// In production, you might parse timestamps from log lines
			// For now, we just stream everything if file was modified after since time
		}

		if err := t.sendLine(ctx, req, line+"\n", seq, sizeLimiter, chunkSender); err != nil {
			if err == errSizeLimitExceeded {
				return "cap_hit"
			}
			return "canceled"
		}

		if timeoutWatcher.Exceeded() {
			return "timeout"
		}
	}

	if err := scanner.Err(); err != nil {
		t.logger.Error("scanner error", "err", err)
		return "error"
	}

	// If not following, we're done
	if !req.GetFollow() {
		return "eof"
	}

	// Follow mode: watch for new data
	return t.followFile(ctx, req, file, seq, sizeLimiter, timeoutWatcher, chunkSender, sinceTime)
}

// followFile watches the file for new data using fsnotify
func (t *FileTailer) followFile(
	ctx context.Context,
	req *agentv1.LogReq,
	file *os.File,
	seq *uint64,
	sizeLimiter *SizeLimiter,
	timeoutWatcher *TimeoutWatcher,
	chunkSender func(*commonv1.LogChunk),
	sinceTime time.Time,
) string {
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		t.logger.Error("failed to create watcher", "err", err)
		return "error"
	}
	defer watcher.Close()

	if err := watcher.Add(file.Name()); err != nil {
		t.logger.Error("failed to watch file", "err", err)
		return "error"
	}

	scanner := bufio.NewScanner(file)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return "canceled"

		case <-ticker.C:
			// Check timeout
			if timeoutWatcher.Exceeded() {
				return "timeout"
			}

			// Try to read new lines
			for scanner.Scan() {
				line := scanner.Text()
				if err := t.sendLine(ctx, req, line+"\n", seq, sizeLimiter, chunkSender); err != nil {
					if err == errSizeLimitExceeded {
						return "cap_hit"
					}
					return "canceled"
				}
			}

			if err := scanner.Err(); err != nil {
				t.logger.Error("scanner error during follow", "err", err)
				return "error"
			}

		case event := <-watcher.Events:
			if event.Op&fsnotify.Write == fsnotify.Write {
				// File was written to, read new lines
				for scanner.Scan() {
					line := scanner.Text()
					if err := t.sendLine(ctx, req, line+"\n", seq, sizeLimiter, chunkSender); err != nil {
						if err == errSizeLimitExceeded {
							return "cap_hit"
						}
						return "canceled"
					}
				}
			} else if event.Op&fsnotify.Remove == fsnotify.Remove || event.Op&fsnotify.Rename == fsnotify.Rename {
				// File was removed or rotated
				t.logger.Info("file removed or rotated", "request_id", req.GetRequestId())
				return "eof"
			}

		case err := <-watcher.Errors:
			t.logger.Error("watcher error", "err", err)
			return "error"
		}
	}
}

// readLastNLines reads the last N lines from a file efficiently
func (t *FileTailer) readLastNLines(file *os.File, n int) ([]string, error) {
	if n <= 0 {
		return nil, nil
	}

	// Get file size
	stat, err := file.Stat()
	if err != nil {
		return nil, err
	}

	fileSize := stat.Size()
	if fileSize == 0 {
		return nil, nil
	}

	// Read file in chunks from the end
	const bufferSize = 4096
	var lines []string
	buffer := make([]byte, bufferSize)
	var leftover []byte

	// Start from the end and work backwards
	offset := fileSize
	for offset > 0 && len(lines) < n {
		readSize := bufferSize
		if offset < int64(bufferSize) {
			readSize = int(offset)
		}

		offset -= int64(readSize)
		_, err := file.ReadAt(buffer[:readSize], offset)
		if err != nil && err != io.EOF {
			return nil, err
		}

		// Combine with leftover from previous chunk
		chunk := append(buffer[:readSize], leftover...)
		leftover = nil

		// Split into lines (reverse order)
		start := len(chunk)
		for i := len(chunk) - 1; i >= 0; i-- {
			if chunk[i] == '\n' {
				if i+1 < start {
					line := string(chunk[i+1 : start])
					lines = append([]string{line}, lines...) // Prepend
					if len(lines) >= n {
						break
					}
				}
				start = i
			}
		}

		// Save incomplete line at the beginning
		if start > 0 {
			leftover = chunk[:start]
		}
	}

	// Handle any remaining data at the beginning of file
	if len(leftover) > 0 && len(lines) < n {
		lines = append([]string{string(leftover)}, lines...)
	}

	// Return only last N lines
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}

	return lines, nil
}

var errSizeLimitExceeded = fmt.Errorf("size limit exceeded")

// sendLine sends a single line as a chunk, applying size limits.
func (t *FileTailer) sendLine(
	ctx context.Context,
	req *agentv1.LogReq,
	line string,
	seq *uint64,
	sizeLimiter *SizeLimiter,
	chunkSender func(*commonv1.LogChunk),
) error {
	data := []byte(line)

	// Check size limit
	if sizeLimiter.Exceeded() {
		return errSizeLimitExceeded
	}

	// Apply size limit (may truncate)
	actualSize := sizeLimiter.Add(len(data))
	if actualSize < len(data) {
		data = data[:actualSize]
	}

	if len(data) == 0 {
		return errSizeLimitExceeded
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
