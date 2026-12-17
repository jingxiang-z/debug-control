package logs

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jingxiang-z/sreplane/internal/agent/limiter"
	"github.com/jingxiang-z/sreplane/internal/operation"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

const logChunkSize = 32 << 10

// Tailer reads files and journal units. Each request owns its stream state.
type Tailer struct {
	logger      *slog.Logger
	openJournal func() (journalReader, error)
}

func NewTailer(logger *slog.Logger) *Tailer {
	return &Tailer{logger: logger, openJournal: openJournal}
}

// ChunkSender returns nil once the chunk has been accepted for delivery.
// A blocked sender must honor the stream context.
type ChunkSender func(context.Context, *agentv1.LogChunk) error

type stream struct {
	result    *agentv1.LogResult
	send      ChunkSender
	rate      *limiter.RateLimiter
	seq       uint64
	limit     uint64
	chunkSize uint64
}

var errByteLimit = errors.New("log byte limit reached")

// Tail returns a terminal result even on failure so the handler can audit it.
func (t *Tailer) Tail(ctx context.Context, req *agentv1.LogRequest, send ChunkSender) (*agentv1.LogResult, error) {
	result := &agentv1.LogResult{RequestId: req.GetRequestId(), AuditId: req.GetAuditId(), StartUnixMs: time.Now().UnixMilli()}
	s := &stream{
		result:    result,
		send:      send,
		rate:      limiter.NewRateLimiter(req.GetMaxRateBytesPerSec()),
		limit:     req.GetMaxBytes(),
		chunkSize: logChunkSize,
	}
	if rate := req.GetMaxRateBytesPerSec(); rate > 0 {
		s.chunkSize = min(s.chunkSize, rate)
	}
	if seconds := req.GetMaxDurationS(); seconds > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(seconds)*time.Second)
		defer cancel()
	}
	err := ctx.Err()
	if err == nil {
		switch {
		case req.GetFilePath() != "":
			err = t.streamFile(ctx, req, s)
		case req.GetJournalUnit() != "":
			err = t.streamJournal(ctx, req, s)
		default:
			err = errors.New("missing log source")
		}
	}
	result.EndUnixMs = time.Now().UnixMilli()
	switch {
	case errors.Is(err, context.Canceled):
		result.EndedReason = operation.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		result.EndedReason = operation.Timeout
	case errors.Is(err, errByteLimit):
		result.EndedReason = operation.LimitExceeded
	case err != nil:
		result.EndedReason = operation.Error
		return result, err
	default:
		result.EndedReason = operation.EOF
	}
	return result, nil
}

// nextSize also bounds file reads by the remaining output budget.
func (s *stream) nextSize(available uint64) uint64 {
	n := min(s.chunkSize, available)
	if s.limit > 0 {
		n = min(n, s.limit-s.result.BytesSent)
	}
	return n
}

// write takes ownership of data. more reports known bytes beyond this buffer,
// so hitting the cap exactly at EOF does not imply truncation.
func (s *stream) write(ctx context.Context, data []byte, more bool) error {
	for len(data) > 0 {
		n := s.nextSize(uint64(len(data)))
		if err := s.rate.Wait(ctx, int(n)); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// The rate timer may fire before the deadline callback runs.
		if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
			return context.DeadlineExceeded
		}
		chunk := &agentv1.LogChunk{RequestId: s.result.RequestId, Seq: s.seq, Data: data[:n:n]}
		if err := s.send(ctx, chunk); err != nil {
			return err
		}
		s.seq++
		s.result.BytesSent += n
		data = data[n:]
		if s.limit > 0 && s.result.BytesSent == s.limit {
			s.result.Truncated = more || len(data) > 0
			return errByteLimit
		}
	}
	return nil
}
