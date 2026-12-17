package executor

import (
	"context"
	"errors"
	"time"

	"github.com/jingxiang-z/sreplane/internal/operation"
	"golang.org/x/sys/unix"
)

func canceledBeforeStart(r *ExecResult, err error) *ExecResult {
	r.Note = operation.Canceled
	if errors.Is(err, context.DeadlineExceeded) {
		r.Note = operation.Timeout
	}
	r.ExitCode = -1
	r.EndUnixMs = time.Now().UnixMilli()
	return r
}

// Observe exit without reaping the leader. Wait releases the PID only after
// the last group signal, so a reused PID cannot target an unrelated command.
func waitForExit(pid int) error {
	var info unix.Siginfo
	for {
		err := unix.Waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOWAIT, nil)
		if err != unix.EINTR {
			return err
		}
	}
}

// A canceled context takes precedence over an overflow or wait failure
// observed while its callback is still waiting to run.
func (e *Executor) terminate(pgid int, ctxErr error, reason string) string {
	if err := unix.Kill(-pgid, unix.SIGKILL); err != nil && err != unix.ESRCH {
		e.logger.Error("failed to kill command group", "pgid", pgid, "err", err)
		return operation.Error
	}
	switch ctxErr {
	case context.DeadlineExceeded:
		return operation.Timeout
	case context.Canceled:
		return operation.Canceled
	default:
		return reason
	}
}
