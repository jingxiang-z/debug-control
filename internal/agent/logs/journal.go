package logs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"syscall"
	"time"

	"github.com/coreos/go-systemd/v22/sdjournal"
	aglimiter "github.com/jingxiang-z/sreplane/internal/agent/limiter"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

type journalReader interface {
	Close() error
	AddMatch(string) error
	SetDataThreshold(uint64) error
	SeekHead() error
	SeekTail() error
	SeekRealtimeUsec(uint64) error
	PreviousSkip(uint64) (uint64, error)
	Next() (uint64, error)
	Wait(time.Duration) int
	GetRealtimeUsec() (uint64, error)
	GetDataValueBytes(string) ([]byte, error)
}

// JournalTailer streams logs from journald.
type JournalTailer struct {
	logger *slog.Logger
	open   func() (journalReader, error)
}

func NewJournalTailer(logger *slog.Logger) *JournalTailer {
	return &JournalTailer{logger: logger, open: func() (journalReader, error) { return sdjournal.NewJournal() }}
}

// TailJournal streams messages matching a system unit.
func (j *JournalTailer) TailJournal(ctx context.Context, req *agentv1.LogRequest, send func(*agentv1.LogChunk)) (*LogResult, error) {
	return runStream(ctx, req, send, j.stream)
}

// The read loop always calls Next first. Land one entry before the requested
// range, or before the first entry if there is not enough history.
func seekJournal(r journalReader, tail uint32, since uint64, follow bool) error {
	if tail == 0 {
		if since > 0 {
			return r.SeekRealtimeUsec(since)
		}
		if !follow {
			return r.SeekHead()
		}
	}
	if err := r.SeekTail(); err != nil {
		return err
	}
	skip := uint64(tail) + 1
	n, err := r.PreviousSkip(skip)
	if err != nil {
		return err
	}
	if n < skip {
		return r.SeekHead()
	}
	return nil
}

func (j *JournalTailer) stream(ctx context.Context, req *agentv1.LogRequest, send func(*agentv1.LogChunk), result *LogResult) error {
	unit := req.GetJournalUnit()
	if !strings.Contains(unit, ".") {
		unit += ".service"
	}
	j.logger.Debug("reading journal", "unit", unit, "request_id", result.RequestID)
	r, err := j.open()
	if err != nil {
		return fmt.Errorf("open journal: %w", err)
	}
	defer r.Close()
	if err := r.AddMatch("_SYSTEMD_UNIT=" + unit); err != nil {
		return fmt.Errorf("match unit: %w", err)
	}
	// Include the field prefix so journald cannot silently truncate a message
	// before the requested byte limit. Zero disables the library threshold.
	limit := req.GetMaxBytes()
	const prefixSize = uint64(len("MESSAGE="))
	var threshold uint64
	if limit > 0 && limit <= ^uint64(0)-prefixSize {
		threshold = limit + prefixSize
	}
	if err := r.SetDataThreshold(threshold); err != nil {
		return fmt.Errorf("set journal data threshold: %w", err)
	}
	since := uint64(max(req.GetSinceUnixMs(), 0)) * 1000
	if err := seekJournal(r, req.GetTailLines(), since, req.GetFollow()); err != nil {
		return fmt.Errorf("seek journal: %w", err)
	}

	var seq uint64
	rate := aglimiter.NewRateLimiter(req.GetMaxRateBytesPerSec())
	chunkSize := uint64(logChunkSize)
	if n := req.GetMaxRateBytesPerSec(); n > 0 {
		chunkSize = min(chunkSize, n)
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := r.Next()
		if err != nil {
			return fmt.Errorf("advance journal: %w", err)
		}
		if n == 0 {
			if !req.GetFollow() {
				return nil
			}
			wait := 100 * time.Millisecond
			if deadline, ok := ctx.Deadline(); ok {
				wait = min(wait, time.Until(deadline))
				if wait <= 0 {
					return context.DeadlineExceeded
				}
			}
			if status := r.Wait(wait); status < 0 {
				return fmt.Errorf("wait for journal: %w", syscall.Errno(-status))
			}
			continue
		}
		if since > 0 {
			ts, err := r.GetRealtimeUsec()
			if err != nil {
				return fmt.Errorf("read journal timestamp: %w", err)
			}
			if ts < since {
				continue
			}
		}
		data, err := r.GetDataValueBytes("MESSAGE")
		if errors.Is(err, syscall.ENOENT) {
			continue
		}
		if err != nil {
			return fmt.Errorf("read journal message: %w", err)
		}
		data = append(data, '\n')
		for len(data) > 0 {
			size := min(uint64(len(data)), chunkSize)
			if limit > 0 {
				size = min(size, limit-result.BytesSent)
			}
			if err := rate.Wait(ctx, int(size)); err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
				return context.DeadlineExceeded
			}
			send(&agentv1.LogChunk{RequestId: result.RequestID, Seq: seq, Data: data[:size:size]})
			if err := ctx.Err(); err != nil {
				return err
			}
			result.BytesSent += size
			seq++
			data = data[size:]
			if limit > 0 && result.BytesSent == limit {
				result.Truncated = len(data) > 0
				return nil
			}
		}
	}
}
