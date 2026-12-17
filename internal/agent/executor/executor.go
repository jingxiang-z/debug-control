package executor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"

	aglimiter "github.com/jingxiang-z/sreplane/internal/agent/limiter"
	"github.com/jingxiang-z/sreplane/internal/operation"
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
}

// Execute runs a command and streams output chunks.
func (e *Executor) Execute(
	ctx context.Context,
	req *agentv1.ExecRequest,
	chunkSender ChunkSender,
) (*ExecResult, error) {
	startTime := time.Now()
	startUnixMs := startTime.UnixMilli()

	result := &ExecResult{
		RequestID:   req.GetRequestId(),
		StartUnixMs: startUnixMs,
	}

	// Basic validation
	if !operation.ValidCommand(req.GetCommand()) {
		return nil, fmt.Errorf("command cannot be empty")
	}

	if req.GetTimeoutSec() == 0 {
		return nil, fmt.Errorf("timeout must be positive")
	}

	if req.GetMaxOutputBytes() == 0 {
		return nil, fmt.Errorf("max output bytes must be positive")
	}

	if ctx.Err() != nil {
		return canceledBeforeStart(result, ctx.Err()), nil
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

	// Let Start reject an already canceled context and close its pipes.
	// Once running, the process group has its own signal policy.
	cmd := exec.CommandContext(execCtx, resolvedPath, req.GetArgs()...)
	cmd.Cancel = nil
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setpgid: true, // Isolate the command and its children from the agent.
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
		if errors.Is(err, execCtx.Err()) {
			return canceledBeforeStart(result, err), nil
		}
		result.Note = operation.FailedToStart
		result.EndUnixMs = time.Now().UnixMilli()
		return result, fmt.Errorf("failed to start command: %w", err)
	}

	e.logger.Debug("command started", "request_id", req.GetRequestId(), "pid", cmd.Process.Pid)

	// Only interruptions signal the group. Both output readers and the
	// cancellation callback can observe the same interruption.
	var killOnce sync.Once
	kill := func(reason string) {
		killOnce.Do(func() {
			result.Note = e.terminate(cmd.Process.Pid, execCtx.Err(), reason)
			// Descendants outside the group may still hold the write ends.
			stdoutPipe.Close()
			stderrPipe.Close()
		})
	}
	callbackDone := make(chan struct{})
	stopWatch := context.AfterFunc(execCtx, func() {
		defer close(callbackDone)
		kill(operation.Canceled)
	})

	// Shared limiter across stdout/stderr
	outputLimiter := aglimiter.NewSizeLimiter(maxOutputBytes)

	// Stream stdout and stderr concurrently
	var wg sync.WaitGroup
	var stdoutErr, stderrErr error
	onOverflow := func() { kill(operation.LimitExceeded) }

	wg.Add(2)

	// Stream stdout
	go func() {
		defer wg.Done()
		bytes, sha, trunc, err := streamOutput(
			execCtx,
			stdoutPipe,
			req.GetRequestId(),
			agentv1.ExecStream_STDOUT,
			outputLimiter,
			chunkSender,
			onOverflow,
		)
		result.BytesStdout = bytes
		result.SHA256StdoutHex = sha
		result.TruncatedStdout = trunc
		stdoutErr = err
	}()

	// Stream stderr
	go func() {
		defer wg.Done()
		bytes, sha, trunc, err := streamOutput(
			execCtx,
			stderrPipe,
			req.GetRequestId(),
			agentv1.ExecStream_STDERR,
			outputLimiter,
			chunkSender,
			onOverflow,
		)
		result.BytesStderr = bytes
		result.SHA256StderrHex = sha
		result.TruncatedStderr = trunc
		stderrErr = err
	}()

	// Wait for streaming to complete
	wg.Wait()

	if stdoutErr != nil && !errors.Is(stdoutErr, execCtx.Err()) && !errors.Is(stdoutErr, os.ErrClosed) {
		e.logger.Error("stdout streaming error", "request_id", req.GetRequestId(), "err", stdoutErr)
	}
	if stderrErr != nil && !errors.Is(stderrErr, execCtx.Err()) && !errors.Is(stderrErr, os.ErrClosed) {
		e.logger.Error("stderr streaming error", "request_id", req.GetRequestId(), "err", stderrErr)
	}

	// Keep the process group ID reserved until the signal sender has stopped.
	if err := waitForExit(cmd.Process.Pid); err != nil {
		e.logger.Error("failed to observe command exit", "err", err)
		kill(operation.Error)
	}
	// Normal completion disarms the callback. If cancellation already won,
	// join the callback before Wait releases the process group ID.
	if !stopWatch() {
		<-callbackDone
	}
	waitErr := cmd.Wait()
	endTime := time.Now()
	result.EndUnixMs = endTime.UnixMilli()
	result.ExitCode = int32(cmd.ProcessState.ExitCode())
	if result.Note == "" {
		// ExitError also covers signal termination, which has no exit code.
		_, exitError := waitErr.(*exec.ExitError)
		if waitErr == nil || exitError && result.ExitCode >= 0 {
			result.Note = operation.Exited
		} else {
			result.Note = operation.Error
		}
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
