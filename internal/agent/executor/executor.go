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

	"github.com/jingxiang-z/debug-control/internal/agent/policy"
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
)

// Executor executes allow-listed commands.
type Executor struct {
	logger      *slog.Logger
	policyCache *policy.Cache
}

// New creates a new Executor.
func New(policyCache *policy.Cache, logger *slog.Logger) *Executor {
	return &Executor{
		logger:      logger,
		policyCache: policyCache,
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
	req *agentv1.ExecReq,
	chunkSender func(*commonv1.ExecChunk),
) (*ExecResult, error) {
	startTime := time.Now()
	startUnixMs := startTime.UnixMilli()

	result := &ExecResult{
		RequestID:   req.GetRequestId(),
		StartUnixMs: startUnixMs,
	}

	// Get policy from cache
	pol, err := e.policyCache.Get()
	if err != nil {
		e.logger.Error("policy unavailable", "request_id", req.GetRequestId(), "err", err)
		return nil, fmt.Errorf("policy check failed: %w", err)
	}

	// Validate command against policy
	resolvedPath, err := policy.ValidateCommand(pol, req.GetCommand())
	if err != nil {
		e.logger.Warn("command denied by policy",
			"request_id", req.GetRequestId(),
			"command", req.GetCommand(),
			"err", err,
		)
		return nil, fmt.Errorf("command denied: %w", err)
	}

	result.ResolvedPath = resolvedPath
	e.logger.Info("executing command",
		"request_id", req.GetRequestId(),
		"command", req.GetCommand(),
		"args", req.GetArgs(),
		"resolved_path", resolvedPath,
	)

	// Apply timeout from policy (use the smaller of request timeout and policy limit)
	timeout := time.Duration(pol.GetMaxExecSec()) * time.Second
	if req.GetTimeoutSec() > 0 {
		reqTimeout := time.Duration(req.GetTimeoutSec()) * time.Second
		if reqTimeout < timeout {
			timeout = reqTimeout
		}
	}

	// Apply output byte limit from policy
	maxOutputBytes := pol.GetMaxExecBytes()
	if req.GetMaxOutputBytes() > 0 && (maxOutputBytes == 0 || req.GetMaxOutputBytes() < maxOutputBytes) {
		maxOutputBytes = req.GetMaxOutputBytes()
	}

	// Create command with timeout context
	execCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cmd := exec.CommandContext(execCtx, resolvedPath, req.GetArgs()...)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setpgid: true, // Create new process group for clean cancellation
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

	// Stream stdout and stderr concurrently
	var wg sync.WaitGroup
	var stdoutErr, stderrErr error

	wg.Add(2)

	// Stream stdout
	go func() {
		defer wg.Done()
		bytes, sha, trunc, err := StreamOutput(
			execCtx,
			stdoutPipe,
			req.GetRequestId(),
			commonv1.ExecStream_STDOUT,
			maxOutputBytes,
			chunkSender,
		)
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
			commonv1.ExecStream_STDERR,
			maxOutputBytes,
			chunkSender,
		)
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
			} else if ctx.Err() == context.Canceled {
				result.Note = "canceled"
				e.logger.Info("command canceled",
					"request_id", req.GetRequestId(),
				)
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
	if result.TruncatedStdout || result.TruncatedStderr {
		if result.Note == "ok" {
			result.Note = "cap_hit"
		}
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
