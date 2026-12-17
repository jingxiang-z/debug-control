package executor

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os/exec"
	"sync"
	"syscall"
	"time"

	aglimiter "github.com/jingxiang-z/sreplane/internal/agent/limiter"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

// Executor executes commands pre-authorized by the control plane.
type Executor struct {
	logger *slog.Logger
}

// New creates a new Executor.
func New(logger *slog.Logger) *Executor {
	return &Executor{
		logger: logger,
	}
}

// ExecResult contains the result of command execution.
type ExecResult struct {
	RequestID       string
	ExitCode        int32
	Note            string
	ResolvedPath    string
	BytesStdout     uint64
	BytesStderr     uint64
	SHA256StdoutHex string
	SHA256StderrHex string
	TruncatedStdout bool
	TruncatedStderr bool
	StartUnixMs     int64
	EndUnixMs       int64
	TimeToKillMs    uint32 // Time from cancel to process termination
}

// Execute runs a command and streams output chunks.
func (e *Executor) Execute(
	ctx context.Context,
	req *agentv1.ExecRequest,
	chunkSender func(*agentv1.ExecChunk),
) (*ExecResult, error) {
	startTime := time.Now()
	startUnixMs := startTime.UnixMilli()

	result := &ExecResult{
		RequestID:   req.GetRequestId(),
		StartUnixMs: startUnixMs,
	}

	// Basic validation
	if req.GetCommand() == "" {
		return nil, fmt.Errorf("command cannot be empty")
	}

	if req.GetTimeoutSec() == 0 {
		return nil, fmt.Errorf("timeout must be positive")
	}

	if req.GetMaxOutputBytes() == 0 {
		return nil, fmt.Errorf("max output bytes must be positive")
	}

	// Resolve command path using PATH lookup
	resolvedPath, err := exec.LookPath(req.GetCommand())
	if err != nil {
		e.logger.Warn("command not found in PATH",
			"request_id", req.GetRequestId(),
			"command", req.GetCommand(),
			"err", err,
		)
		return nil, fmt.Errorf("command %q not found in PATH: %w", req.GetCommand(), err)
	}

	result.ResolvedPath = resolvedPath
	e.logger.Info("executing command",
		"request_id", req.GetRequestId(),
		"command", req.GetCommand(),
		"args", req.GetArgs(),
		"resolved_path", resolvedPath,
		"actor", req.GetActor(),
	)

	// Use timeout and output limits from request
	timeout := time.Duration(req.GetTimeoutSec()) * time.Second
	maxOutputBytes := req.GetMaxOutputBytes()

	// Create command with timeout context
	execCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Use exec.Command (not CommandContext) so we can implement graceful kill
	cmd := exec.Command(resolvedPath, req.GetArgs()...)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setpgid: true, // Create new process group for graceful cancellation
	}

	// Create pipes for stdout and stderr
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("failed to create stdout pipe: %w", err)
	}

	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("failed to create stderr pipe: %w", err)
	}

	// Start the command
	if err := cmd.Start(); err != nil {
		result.Note = "failed_to_start"
		result.EndUnixMs = time.Now().UnixMilli()
		return result, fmt.Errorf("failed to start command: %w", err)
	}

	e.logger.Debug("command started", "request_id", req.GetRequestId(), "pid", cmd.Process.Pid)

	// Track cancellation details for graceful shutdown
	var cancelTime time.Time
	var killWasForced bool
	var killMu sync.Mutex

	// Monitor for cancellation/timeout and implement graceful shutdown
	cancelDone := make(chan struct{})
	cancelComplete := make(chan struct{}) // Signals when cancel goroutine has finished
	go func() {
		defer close(cancelComplete) // Signal completion when goroutine exits

		select {
		case <-execCtx.Done():
			// Context was canceled or timed out
		case <-cancelDone:
			// Process completed normally before cancellation
			return
		}

		killMu.Lock()
		cancelTime = time.Now()
		killMu.Unlock()

		// Check if this is a timeout or cancellation
		if execCtx.Err() == context.DeadlineExceeded {
			// Timeout - kill immediately with SIGKILL
			e.logger.Info("timeout expired, sending SIGKILL",
				"request_id", req.GetRequestId(),
				"pid", cmd.Process.Pid,
				"timeout", timeout,
			)

			pgid := cmd.Process.Pid
			if err := syscall.Kill(-pgid, syscall.SIGKILL); err != nil {
				e.logger.Error("failed to send SIGKILL on timeout", "request_id", req.GetRequestId(), "err", err)
			}
		} else {
			// Cancellation - try graceful shutdown first
			e.logger.Info("cancellation requested, sending SIGTERM",
				"request_id", req.GetRequestId(),
				"pid", cmd.Process.Pid,
			)

			// Send SIGTERM to the process group
			pgid := cmd.Process.Pid
			if err := syscall.Kill(-pgid, syscall.SIGTERM); err != nil {
				e.logger.Warn("failed to send SIGTERM", "request_id", req.GetRequestId(), "err", err)
			}

			// Wait up to 5 seconds for graceful shutdown
			gracePeriod := 5 * time.Second
			graceTimer := time.NewTimer(gracePeriod)
			defer graceTimer.Stop()

			select {
			case <-cancelDone:
				// Process exited gracefully
				e.logger.Info("process terminated gracefully",
					"request_id", req.GetRequestId(),
					"duration", time.Since(cancelTime),
				)
			case <-graceTimer.C:
				// Grace period expired, send SIGKILL
				killMu.Lock()
				killWasForced = true
				killMu.Unlock()

				e.logger.Warn("grace period expired, sending SIGKILL",
					"request_id", req.GetRequestId(),
					"grace_period", gracePeriod,
				)

				if err := syscall.Kill(-pgid, syscall.SIGKILL); err != nil {
					e.logger.Error("failed to send SIGKILL", "request_id", req.GetRequestId(), "err", err)
				}
			}
		}
	}()

	// Shared limiter across stdout/stderr
	outputLimiter := aglimiter.NewSizeLimiter(maxOutputBytes)

	// Stream stdout and stderr concurrently
	var wg sync.WaitGroup
	var stdoutErr, stderrErr error

	// A writer can block forever once either pipe stops being read. Kill
	// the group before waiting for the other reader, which can then drain
	// any buffered data. Only the first overflow needs to signal the group.
	var capped bool
	stopForOverflow := sync.OnceFunc(func() {
		if execCtx.Err() != nil {
			return
		}
		capped = true
		if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil && err != syscall.ESRCH {
			e.logger.Error("failed to stop command at output limit", "request_id", req.GetRequestId(), "err", err)
		}
	})

	wg.Add(2)

	// Stream stdout
	go func() {
		defer wg.Done()
		bytes, sha, trunc, err := StreamOutput(
			execCtx,
			stdoutPipe,
			req.GetRequestId(),
			agentv1.ExecStream_STDOUT,
			outputLimiter,
			chunkSender,
		)
		if trunc {
			stopForOverflow()
		}
		result.BytesStdout = bytes
		result.SHA256StdoutHex = sha
		result.TruncatedStdout = trunc
		stdoutErr = err
	}()

	// Stream stderr
	go func() {
		defer wg.Done()
		bytes, sha, trunc, err := StreamOutput(
			execCtx,
			stderrPipe,
			req.GetRequestId(),
			agentv1.ExecStream_STDERR,
			outputLimiter,
			chunkSender,
		)
		if trunc {
			stopForOverflow()
		}
		result.BytesStderr = bytes
		result.SHA256StderrHex = sha
		result.TruncatedStderr = trunc
		stderrErr = err
	}()

	// Wait for streaming to complete
	wg.Wait()

	if stdoutErr != nil && stdoutErr != io.EOF {
		e.logger.Error("stdout streaming error", "request_id", req.GetRequestId(), "err", stdoutErr)
	}
	if stderrErr != nil && stderrErr != io.EOF {
		e.logger.Error("stderr streaming error", "request_id", req.GetRequestId(), "err", stderrErr)
	}

	// Wait for command to exit
	waitErr := cmd.Wait()
	endTime := time.Now()
	result.EndUnixMs = endTime.UnixMilli()

	// Signal that process has exited (for graceful cancellation goroutine)
	close(cancelDone)

	// Wait for cancellation goroutine to complete before reading final state
	<-cancelComplete

	// Determine exit status and note
	if waitErr != nil {
		if exitErr, ok := waitErr.(*exec.ExitError); ok {
			result.ExitCode = int32(exitErr.ExitCode())
			if execCtx.Err() == context.DeadlineExceeded {
				result.Note = "timeout"
				e.logger.Info("command timed out",
					"request_id", req.GetRequestId(),
					"timeout", timeout,
				)
			} else if ctx.Err() == context.Canceled || execCtx.Err() == context.Canceled {
				// Cancellation occurred - determine if graceful or forced
				killMu.Lock()
				wasCanceled := !cancelTime.IsZero()
				wasForced := killWasForced
				if wasCanceled {
					timeToKill := endTime.Sub(cancelTime)
					result.TimeToKillMs = uint32(timeToKill.Milliseconds())
				}
				killMu.Unlock()

				if wasCanceled {
					if wasForced {
						result.Note = "canceled_forced"
						e.logger.Info("command killed forcefully after grace period",
							"request_id", req.GetRequestId(),
							"time_to_kill_ms", result.TimeToKillMs,
						)
					} else {
						result.Note = "canceled_graceful"
						e.logger.Info("command terminated gracefully",
							"request_id", req.GetRequestId(),
							"time_to_kill_ms", result.TimeToKillMs,
						)
					}
				} else {
					// Canceled before command started
					result.Note = "canceled"
					e.logger.Info("command canceled",
						"request_id", req.GetRequestId(),
					)
				}
			} else {
				result.Note = "failed"
			}
		} else {
			// Failed to start or other error
			result.ExitCode = -1
			result.Note = "error"
			e.logger.Error("command failed", "request_id", req.GetRequestId(), "err", waitErr)
		}
	} else {
		// Success
		result.ExitCode = 0
		result.Note = "ok"
	}

	// Check if truncated due to byte cap
	if capped {
		result.Note = "cap_hit"
		e.logger.Info("output truncated due to byte cap",
			"request_id", req.GetRequestId(),
			"max_bytes", maxOutputBytes,
		)
	}

	duration := endTime.Sub(startTime)
	e.logger.Info("command completed",
		"request_id", req.GetRequestId(),
		"exit_code", result.ExitCode,
		"note", result.Note,
		"duration", duration,
		"stdout_bytes", result.BytesStdout,
		"stderr_bytes", result.BytesStderr,
	)

	return result, nil
}
