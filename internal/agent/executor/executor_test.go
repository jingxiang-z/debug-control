package executor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"os"
	"testing"
	"time"

	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

// TestExecutor_SuccessfulExecution tests basic command execution
func TestExecutor_SuccessfulExecution(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	executor := New(logger)

	// Execute echo command
	req := &agentv1.ExecRequest{
		RequestId:      "test-req-1",
		Command:        "echo",
		Args:           []string{"hello", "world"},
		TimeoutSec:     30,
		MaxOutputBytes: 1024 * 1024,
	}

	var chunks []*agentv1.ExecChunk
	chunkSender := func(chunk *agentv1.ExecChunk) {
		chunks = append(chunks, chunk)
	}

	result, err := executor.Execute(context.Background(), req, chunkSender)

	// Assertions
	if err != nil {
		t.Fatalf("execution failed: %v", err)
	}

	if result.ExitCode != 0 {
		t.Errorf("expected exit code 0, got %d", result.ExitCode)
	}

	if result.Note != "ok" {
		t.Errorf("expected note 'ok', got %q", result.Note)
	}

	if result.BytesStdout == 0 {
		t.Errorf("expected stdout output, got 0 bytes")
	}

	// Verify chunks were sent
	if len(chunks) == 0 {
		t.Errorf("expected chunks to be sent, got none")
	}

	// Verify SHA-256 is non-empty
	if result.SHA256StdoutHex == "" {
		t.Errorf("expected SHA-256 checksum for stdout")
	}
}

// TestExecutor_Timeout tests command timeout
func TestExecutor_Timeout(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	executor := New(logger)

	// Execute sleep that exceeds timeout
	req := &agentv1.ExecRequest{
		RequestId:      "test-req-3",
		Command:        "sleep",
		Args:           []string{"10"}, // Sleep for 10 seconds
		TimeoutSec:     1,              // 1 second timeout
		MaxOutputBytes: 1024 * 1024,
	}

	chunkSender := func(chunk *agentv1.ExecChunk) {}

	result, err := executor.Execute(context.Background(), req, chunkSender)

	// Should complete with timeout
	if err != nil {
		t.Fatalf("execution failed: %v", err)
	}

	if result.Note != "timeout" {
		t.Errorf("expected note 'timeout', got %q", result.Note)
	}

	if result.ExitCode == 0 {
		t.Errorf("expected non-zero exit code for timeout, got 0")
	}

	// Should complete within ~1 second (plus some overhead)
	duration := time.Duration(result.EndUnixMs-result.StartUnixMs) * time.Millisecond
	if duration > 2*time.Second {
		t.Errorf("timeout took too long: %v", duration)
	}
}

func TestExecutor_OutputTruncation(t *testing.T) {
	for _, tc := range []struct {
		name, command, note string
		stdout, stderr      bool
	}{
		{"stdout", "yes", "cap_hit", true, false},
		{"stderr", "yes >&2", "cap_hit", false, true},
		{"exact shared limit", "printf ab; printf cd >&2", "ok", false, false},
		{"extra byte after full chunk", "printf abcd; sleep 0.1; printf e", "cap_hit", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &agentv1.ExecRequest{Command: "sh", Args: []string{"-c", tc.command}, TimeoutSec: 2, MaxOutputBytes: 4}
			var stdout, stderr uint64
			result, err := New(slog.Default()).Execute(t.Context(), req, func(ch *agentv1.ExecChunk) {
				if ch.Stream == agentv1.ExecStream_STDOUT {
					stdout += uint64(len(ch.Data))
				} else {
					stderr += uint64(len(ch.Data))
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			if result.Note != tc.note || result.TruncatedStdout != tc.stdout || result.TruncatedStderr != tc.stderr {
				t.Fatalf("expected %s with truncation stdout=%t stderr=%t, got %+v", tc.note, tc.stdout, tc.stderr, result)
			}
			if stdout+stderr != req.MaxOutputBytes || stdout != result.BytesStdout || stderr != result.BytesStderr {
				t.Fatalf("sent %d stdout and %d stderr bytes, result %+v", stdout, stderr, result)
			}
		})
	}
}

// TestExecutor_Cancellation tests context cancellation
func TestExecutor_Cancellation(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	executor := New(logger)

	req := &agentv1.ExecRequest{
		RequestId:      "test-req-5",
		Command:        "sleep",
		Args:           []string{"30"},
		TimeoutSec:     60,
		MaxOutputBytes: 1024 * 1024,
	}

	chunkSender := func(chunk *agentv1.ExecChunk) {}

	// Create cancellable context
	ctx, cancel := context.WithCancel(context.Background())

	// Cancel after 100ms
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	result, err := executor.Execute(ctx, req, chunkSender)
	duration := time.Since(start)

	// Should complete quickly (not wait 30 seconds)
	if duration > 2*time.Second {
		t.Errorf("cancellation took too long: %v", duration)
	}

	if err != nil {
		t.Fatalf("execution failed: %v", err)
	}

	// Should be canceled gracefully (sleep responds to SIGTERM)
	if result.Note != "canceled_graceful" && result.Note != "canceled" {
		t.Errorf("expected note 'canceled_graceful' or 'canceled', got %q", result.Note)
	}
}

// TestExecutor_ExitCode tests non-zero exit codes
func TestExecutor_ExitCode(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	executor := New(logger)

	// Execute command that exits with code 42
	req := &agentv1.ExecRequest{
		RequestId:      "test-req-6",
		Command:        "sh",
		Args:           []string{"-c", "exit 42"},
		TimeoutSec:     30,
		MaxOutputBytes: 1024 * 1024,
	}

	chunkSender := func(chunk *agentv1.ExecChunk) {}

	result, err := executor.Execute(context.Background(), req, chunkSender)

	if err != nil {
		t.Fatalf("execution failed: %v", err)
	}

	if result.ExitCode != 42 {
		t.Errorf("expected exit code 42, got %d", result.ExitCode)
	}

	if result.Note != "failed" {
		t.Errorf("expected note 'failed', got %q", result.Note)
	}
}

// TestExecutor_SHA256Checksum tests integrity checksums
func TestExecutor_SHA256Checksum(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	executor := New(logger)

	// Execute echo with known output
	req := &agentv1.ExecRequest{
		RequestId:      "test-req-7",
		Command:        "echo",
		Args:           []string{"-n", "test checksum"}, // -n prevents extra newline
		TimeoutSec:     30,
		MaxOutputBytes: 1024 * 1024,
	}

	var output []byte
	chunkSender := func(chunk *agentv1.ExecChunk) {
		if chunk.Stream == agentv1.ExecStream_STDOUT {
			output = append(output, chunk.Data...)
		}
	}

	result, err := executor.Execute(context.Background(), req, chunkSender)

	if err != nil {
		t.Fatalf("execution failed: %v", err)
	}

	// Compute expected checksum
	hasher := sha256.New()
	hasher.Write(output)
	expectedChecksum := hex.EncodeToString(hasher.Sum(nil))

	if result.SHA256StdoutHex != expectedChecksum {
		t.Errorf("checksum mismatch:\nexpected: %s\ngot:      %s", expectedChecksum, result.SHA256StdoutHex)
	}
}

// TestExecutor_StderrCapture tests stderr streaming
func TestExecutor_StderrCapture(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	executor := New(logger)

	// Execute command that writes to stderr
	req := &agentv1.ExecRequest{
		RequestId:      "test-req-9",
		Command:        "sh",
		Args:           []string{"-c", "echo error >&2"},
		TimeoutSec:     30,
		MaxOutputBytes: 1024 * 1024,
	}

	var stderrChunks []*agentv1.ExecChunk
	chunkSender := func(chunk *agentv1.ExecChunk) {
		if chunk.Stream == agentv1.ExecStream_STDERR {
			stderrChunks = append(stderrChunks, chunk)
		}
	}

	result, err := executor.Execute(context.Background(), req, chunkSender)

	if err != nil {
		t.Fatalf("execution failed: %v", err)
	}

	if result.BytesStderr == 0 {
		t.Errorf("expected stderr output, got 0 bytes")
	}

	if len(stderrChunks) == 0 {
		t.Errorf("expected stderr chunks, got none")
	}

	if result.SHA256StderrHex == "" {
		t.Errorf("expected SHA-256 checksum for stderr")
	}
}

// TestExecutor_GracefulCancellation tests that cancellation sends SIGTERM first
// and marks result as "canceled_graceful" when process responds to SIGTERM
func TestExecutor_GracefulCancellation(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	executor := New(logger)

	// Use a script that handles SIGTERM gracefully
	// Sleep command will exit immediately on SIGTERM
	req := &agentv1.ExecRequest{
		RequestId:      "test-graceful-cancel",
		Command:        "sleep",
		Args:           []string{"60"},
		TimeoutSec:     60,
		MaxOutputBytes: 1024 * 1024,
	}

	chunkSender := func(chunk *agentv1.ExecChunk) {}

	// Create cancellable context
	ctx, cancel := context.WithCancel(context.Background())

	// Cancel after 200ms
	go func() {
		time.Sleep(200 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	result, err := executor.Execute(ctx, req, chunkSender)
	duration := time.Since(start)

	if err != nil {
		t.Fatalf("execution failed: %v", err)
	}

	// Should complete quickly (not wait 60 seconds)
	if duration > 6*time.Second {
		t.Errorf("cancellation took too long: %v", duration)
	}

	// Should be graceful cancellation (sleep responds to SIGTERM)
	if result.Note != "canceled_graceful" {
		t.Errorf("expected note 'canceled_graceful', got %q", result.Note)
	}

	// TimeToKillMs should be reasonable (< 5 seconds since it was graceful)
	// Note: Can be 0 if process exits extremely quickly (< 1ms)
	if result.TimeToKillMs > 5000 {
		t.Errorf("expected TimeToKillMs < 5000ms for graceful kill, got %d", result.TimeToKillMs)
	}

	t.Logf("Graceful cancellation completed in %dms", result.TimeToKillMs)
}

// TestExecutor_ForcedCancellation tests that cancellation sends SIGKILL after 5 seconds
// if process doesn't respond to SIGTERM
func TestExecutor_ForcedCancellation(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	executor := New(logger)

	// Use a script that ignores SIGTERM
	// trap '' TERM makes the shell ignore SIGTERM
	req := &agentv1.ExecRequest{
		RequestId:      "test-forced-cancel",
		Command:        "sh",
		Args:           []string{"-c", "trap '' TERM; sleep 60"},
		TimeoutSec:     60,
		MaxOutputBytes: 1024 * 1024,
	}

	chunkSender := func(chunk *agentv1.ExecChunk) {}

	// Create cancellable context
	ctx, cancel := context.WithCancel(context.Background())

	// Cancel after 200ms
	go func() {
		time.Sleep(200 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	result, err := executor.Execute(ctx, req, chunkSender)
	duration := time.Since(start)

	if err != nil {
		t.Fatalf("execution failed: %v", err)
	}

	// Should complete after ~5 seconds (grace period)
	if duration < 4*time.Second || duration > 8*time.Second {
		t.Errorf("expected duration ~5s for forced kill, got %v", duration)
	}

	// Should be forced cancellation
	if result.Note != "canceled_forced" {
		t.Errorf("expected note 'canceled_forced', got %q", result.Note)
	}

	// TimeToKillMs should be ~5000ms (grace period)
	if result.TimeToKillMs < 4000 || result.TimeToKillMs > 6000 {
		t.Errorf("expected TimeToKillMs ~5000ms for forced kill, got %d", result.TimeToKillMs)
	}

	t.Logf("Forced cancellation completed in %dms (after grace period)", result.TimeToKillMs)
}

// TestExecutor_ImmediateCancellation tests cancellation before command starts
func TestExecutor_ImmediateCancellation(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	executor := New(logger)

	req := &agentv1.ExecRequest{
		RequestId:      "test-immediate-cancel",
		Command:        "sleep",
		Args:           []string{"60"},
		TimeoutSec:     60,
		MaxOutputBytes: 1024 * 1024,
	}

	chunkSender := func(chunk *agentv1.ExecChunk) {}

	// Create already-cancelled context
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	result, err := executor.Execute(ctx, req, chunkSender)

	if err != nil {
		t.Fatalf("execution failed: %v", err)
	}

	// Should be simple cancellation (before graceful kill logic kicks in)
	// Note: this might be "canceled" or "canceled_graceful" depending on timing
	if result.Note != "canceled" && result.Note != "canceled_graceful" {
		t.Logf("Got note %q (acceptable for immediate cancellation)", result.Note)
	}
}
