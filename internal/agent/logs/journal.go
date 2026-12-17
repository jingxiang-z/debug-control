package logs

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"syscall"
	"time"

	"github.com/coreos/go-systemd/v22/sdjournal"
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

func openJournal() (journalReader, error) { return sdjournal.NewJournal() }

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

func (t *Tailer) streamJournal(ctx context.Context, req *agentv1.LogRequest, out *stream) error {
	unit := req.GetJournalUnit()
	if !strings.Contains(unit, ".") {
		unit += ".service"
	}
	t.logger.Debug("reading journal", "unit", unit, "request_id", req.GetRequestId())
	r, err := t.openJournal()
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
		if err := out.write(ctx, append(data, '\n'), false); err != nil {
			return err
		}
	}
}
