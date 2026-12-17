package logs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"syscall"
	"time"

	aglimiter "github.com/jingxiang-z/sreplane/internal/agent/limiter"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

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

type fileCursor struct {
	file        *os.File
	end, offset int64
	last        []byte
}

// Open without waiting for a FIFO writer and validate the opened descriptor
// so a path replacement cannot bypass the regular-file check.
func openLogFile(path string) (*fileCursor, error) {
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
	return &fileCursor{file: f, end: info.Size()}, nil
}

const fileChunkSize = 32 << 10

// TailFile streams the selected bytes, then optionally follows the file by name.
func (t *FileTailer) TailFile(ctx context.Context, req *agentv1.LogRequest, send func(*agentv1.LogChunk)) (*LogResult, error) {
	result := &LogResult{RequestID: req.GetRequestId(), StartUnixMs: time.Now().UnixMilli()}
	if seconds := req.GetMaxDurationS(); seconds > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(seconds)*time.Second)
		defer cancel()
	}
	err := t.stream(ctx, req, send, result)
	result.EndUnixMs = time.Now().UnixMilli()
	switch {
	case errors.Is(err, context.Canceled):
		result.EndedReason = "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		result.EndedReason = "timeout"
	case err != nil:
		result.EndedReason = "error"
		return result, err
	case req.GetMaxBytes() > 0 && result.BytesSent == req.GetMaxBytes():
		result.EndedReason = "cap_hit"
	default:
		result.EndedReason = "eof"
	}
	return result, nil
}

// tailOffset counts delimiters backwards without retaining whole lines.
func tailOffset(ctx context.Context, f *os.File, end int64, lines uint32) (int64, error) {
	var buf [fileChunkSize]byte
	for pos := end; pos > 0; {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		size := min(pos, int64(len(buf)))
		pos -= size
		if _, err := f.ReadAt(buf[:size], pos); err != nil {
			if errors.Is(err, io.EOF) { // Truncated during the scan.
				return 0, nil
			}
			return 0, err
		}
		for i := size - 1; i >= 0; i-- {
			if buf[i] == '\n' && pos+i != end-1 {
				lines--
				if lines == 0 {
					return pos + i + 1, nil
				}
			}
		}
	}
	return 0, nil
}

func (t *FileTailer) stream(ctx context.Context, req *agentv1.LogRequest, send func(*agentv1.LogChunk), result *LogResult) error {
	if req.GetSinceUnixMs() != 0 {
		return errors.New("since requires a journal unit")
	}
	path := req.GetFilePath()
	cursor, err := openLogFile(path)
	if err != nil {
		return err
	}
	defer func() { cursor.file.Close() }()
	if req.GetTailLines() > 0 {
		cursor.offset, err = tailOffset(ctx, cursor.file, cursor.end, req.GetTailLines())
		if err != nil {
			return err
		}
	} else if req.GetFollow() {
		cursor.offset = cursor.end
		cursor.last = make([]byte, min(cursor.end, sampleSize))
		if _, err := cursor.file.ReadAt(cursor.last, cursor.end-int64(len(cursor.last))); err != nil && !errors.Is(err, io.EOF) {
			return err
		}
	}

	var seq uint64
	rate := aglimiter.NewRateLimiter(req.GetMaxRateBytesPerSec())
	limit := req.GetMaxBytes()
	chunkSize := uint64(fileChunkSize)
	if r := req.GetMaxRateBytesPerSec(); r > 0 {
		chunkSize = min(chunkSize, r)
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		size := min(chunkSize, uint64(cursor.end-cursor.offset))
		if limit > 0 {
			size = min(size, limit-result.BytesSent)
		}
		data := make([]byte, size)
		n, err := cursor.file.ReadAt(data, cursor.offset)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if n == 0 {
			if !req.GetFollow() {
				return nil
			}
			if err := cursor.follow(ctx, t.logger); err != nil {
				return err
			}
			continue
		}
		if err := rate.Wait(ctx, n); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
			return context.DeadlineExceeded
		}
		send(&agentv1.LogChunk{RequestId: result.RequestID, Seq: seq, Data: data[:n]})
		if err := ctx.Err(); err != nil {
			return err
		}
		seq++
		cursor.offset += int64(n)
		result.BytesSent += uint64(n)
		if limit > 0 && result.BytesSent == limit {
			result.Truncated = cursor.offset < cursor.end
			return nil
		}
		cursor.last = data[max(0, n-sampleSize):n]
	}
}

const sampleSize = 64

// follow refreshes the readable range at EOF. Keep the old descriptor while
// the name is missing so writes during a rename are still readable.
func (c *fileCursor) follow(ctx context.Context, logger *slog.Logger) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(100 * time.Millisecond):
	}
	info, err := c.file.Stat()
	if err != nil {
		return err
	}
	c.end = info.Size()
	// A copy-truncated file may already have regrown past our offset.
	var sample [sampleSize]byte
	if c.end >= c.offset && len(c.last) > 0 {
		if _, err := c.file.ReadAt(sample[:len(c.last)], c.offset-int64(len(c.last))); err != nil && !errors.Is(err, io.EOF) {
			return err
		}
	}
	if c.end < c.offset || !bytes.Equal(c.last, sample[:len(c.last)]) {
		c.offset, c.last = 0, nil
	}
	if c.offset < c.end {
		return nil
	}

	path := c.file.Name()
	current, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if os.SameFile(info, current) {
		return nil
	}
	next, err := openLogFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	c.file.Close()
	*c = *next
	logger.Debug("following replacement log file", "path", path)
	return nil
}
