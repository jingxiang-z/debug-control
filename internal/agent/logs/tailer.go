package logs

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"syscall"
	"time"

	"github.com/fsnotify/fsnotify"
	aglimiter "github.com/jingxiang-z/sreplane/internal/agent/limiter"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

var fsnotifyNewWatcher = fsnotify.NewWatcher

// FileTailer streams log data from files.
type FileTailer struct {
	logger *slog.Logger
}

// NewFileTailer creates a new file tailer.
func NewFileTailer(logger *slog.Logger) *FileTailer {
	return &FileTailer{
		logger: logger,
	}
}

// LogResult contains the result of log streaming.
type LogResult struct {
	RequestID   string
	BytesSent   uint64
	Truncated   bool
	EndedReason string
	StartUnixMs int64
	EndUnixMs   int64
}

// Open without waiting for a FIFO writer and validate the opened descriptor
// so a path replacement cannot bypass the regular-file check.
func openLogFile(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOCTTY, 0)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if !info.Mode().IsRegular() {
		f.Close()
		return nil, fmt.Errorf("log source must be a regular file")
	}
	return f, nil
}

// TailFile streams logs from a file.
func (t *FileTailer) TailFile(
	ctx context.Context,
	req *agentv1.LogRequest,
	chunkSender func(*agentv1.LogChunk),
) (*LogResult, error) {
	startTime := time.Now()
	filePath := req.GetFilePath()

	t.logger.Info("starting file tail",
		"request_id", req.GetRequestId(),
		"file_path", filePath,
		"follow", req.GetFollow(),
		"tail_lines", req.GetTailLines(),
	)

	// 1. Create limiters
	sizeLimiter := aglimiter.NewSizeLimiter(req.GetMaxBytes())
	timeoutWatcher := NewTimeoutWatcher(req.GetMaxDurationS())
	rateLimiter := aglimiter.NewRateLimiter(req.GetMaxRateBytesPerSec())

	// 2. Open file
	file, err := openLogFile(filePath)
	if err != nil {
		t.logger.Error("failed to open file",
			"request_id", req.GetRequestId(),
			"file_path", filePath,
			"err", err,
		)
		return &LogResult{
			RequestID:   req.GetRequestId(),
			EndedReason: "error",
			StartUnixMs: startTime.UnixMilli(),
			EndUnixMs:   time.Now().UnixMilli(),
		}, fmt.Errorf("failed to open file: %w", err)
	}
	defer file.Close()

	// 3. Handle tail_lines if specified
	var seq uint64
	endedReason := "eof"

	if req.GetTailLines() > 0 && !req.GetFollow() {
		// Read last N lines without follow
		lines, err := t.readLastNLines(ctx, file, int(req.GetTailLines()))
		if ctx.Err() != nil {
			endedReason = "canceled"
			goto done
		}
		if err != nil && err != io.EOF {
			t.logger.Error("failed to read last N lines",
				"request_id", req.GetRequestId(),
				"err", err,
			)
			return &LogResult{
				RequestID:   req.GetRequestId(),
				EndedReason: "error",
				StartUnixMs: startTime.UnixMilli(),
				EndUnixMs:   time.Now().UnixMilli(),
			}, err
		}

		// Send the lines
		for _, line := range lines {
			if err := t.sendLine(ctx, req, line+"\n", &seq, sizeLimiter, rateLimiter, chunkSender); err != nil {
				switch {
				case errors.Is(err, errSizeLimitExceeded):
					endedReason = "cap_hit"
				case errors.Is(err, context.Canceled):
					endedReason = "canceled"
				default:
					endedReason = "error"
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
			lines, err := t.readLastNLines(ctx, file, int(req.GetTailLines()))
			if ctx.Err() != nil {
				endedReason = "canceled"
				goto done
			}
			if err != nil && err != io.EOF {
				t.logger.Error("failed to read last N lines before follow",
					"request_id", req.GetRequestId(),
					"err", err,
				)
			} else {
				// Send initial lines
				for _, line := range lines {
					if err := t.sendLine(ctx, req, line+"\n", &seq, sizeLimiter, rateLimiter, chunkSender); err != nil {
						if errors.Is(err, errSizeLimitExceeded) {
							endedReason = "cap_hit"
							goto done
						}
						if errors.Is(err, context.Canceled) {
							endedReason = "canceled"
							goto done
						}
						endedReason = "error"
						goto done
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
		endedReason = t.streamFile(ctx, req, file, &seq, sizeLimiter, timeoutWatcher, rateLimiter, chunkSender)
	}

done:
	// Build result
	result := &LogResult{
		RequestID:   req.GetRequestId(),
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
	req *agentv1.LogRequest,
	file *os.File,
	seq *uint64,
	sizeLimiter *aglimiter.SizeLimiter,
	timeoutWatcher *TimeoutWatcher,
	rateLimiter *aglimiter.RateLimiter,
	chunkSender func(*agentv1.LogChunk),
) string {
	scanner := bufio.NewScanner(file)
	// Read existing content
	for scanner.Scan() {
		select {
		case <-ctx.Done():
			return "canceled"
		default:
		}

		line := scanner.Text()

		if err := t.sendLine(ctx, req, line+"\n", seq, sizeLimiter, rateLimiter, chunkSender); err != nil {
			if errors.Is(err, errSizeLimitExceeded) {
				return "cap_hit"
			}
			if errors.Is(err, context.Canceled) {
				return "canceled"
			}
			return "error"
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
	return t.followFile(ctx, req, file, seq, sizeLimiter, timeoutWatcher, rateLimiter, chunkSender)
}

// followFile watches the file for new data using fsnotify
func (t *FileTailer) followFile(
	ctx context.Context,
	req *agentv1.LogRequest,
	file *os.File,
	seq *uint64,
	sizeLimiter *aglimiter.SizeLimiter,
	timeoutWatcher *TimeoutWatcher,
	rateLimiter *aglimiter.RateLimiter,
	chunkSender func(*agentv1.LogChunk),
) string {
	watcher, err := fsnotifyNewWatcher()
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
				if err := t.sendLine(ctx, req, line+"\n", seq, sizeLimiter, rateLimiter, chunkSender); err != nil {
					if errors.Is(err, errSizeLimitExceeded) {
						return "cap_hit"
					}
					if errors.Is(err, context.Canceled) {
						return "canceled"
					}
					return "error"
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
					if err := t.sendLine(ctx, req, line+"\n", seq, sizeLimiter, rateLimiter, chunkSender); err != nil {
						if errors.Is(err, errSizeLimitExceeded) {
							return "cap_hit"
						}
						if errors.Is(err, context.Canceled) {
							return "canceled"
						}
						return "error"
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
func (t *FileTailer) readLastNLines(ctx context.Context, file *os.File, n int) ([]string, error) {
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
		if err := ctx.Err(); err != nil {
			return nil, err
		}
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
	req *agentv1.LogRequest,
	line string,
	seq *uint64,
	sizeLimiter *aglimiter.SizeLimiter,
	rateLimiter *aglimiter.RateLimiter,
	chunkSender func(*agentv1.LogChunk),
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	data := []byte(line)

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
	chunk := &agentv1.LogChunk{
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
