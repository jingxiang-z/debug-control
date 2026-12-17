package executor

import (
	"context"
	"errors"
	"time"

	"golang.org/x/sys/unix"
)

var (
	errOutputLimit = errors.New("output limit exceeded")
	errCompleted   = errors.New("command finished")
	errWait        = errors.New("cannot observe command exit")
)

func canceledBeforeStart(r *ExecResult, err error) *ExecResult {
	r.Note = "canceled"
	if errors.Is(err, context.DeadlineExceeded) {
		r.Note = "timeout"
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

// All interruptions stop the whole group immediately. The cause determines
// the result independently of the leader's exit status.
func (e *Executor) terminate(pgid int, cause error) string {
	if cause == errCompleted {
		return ""
	}
	if err := unix.Kill(-pgid, unix.SIGKILL); err != nil && err != unix.ESRCH {
		e.logger.Error("failed to kill command group", "pgid", pgid, "err", err)
		return "error"
	}
	switch cause {
	case errWait:
		return "error"
	case errOutputLimit:
		return "cap_hit"
	case context.DeadlineExceeded:
		return "timeout"
	default:
		return "canceled"
	}
}
