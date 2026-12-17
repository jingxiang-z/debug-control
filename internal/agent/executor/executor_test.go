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
	chunkSender := func(_ context.Context, chunk *agentv1.ExecChunk) error {
		chunks = append(chunks, chunk)
		return nil
	}

	result, err := executor.Execute(context.Background(), req, chunkSender)

	// Assertions
	if err != nil {
		t.Fatalf("execution failed: %v", err)
	}

	if result.ExitCode != 0 {
		t.Errorf("expected exit code 0, got %d", result.ExitCode)
	}

	if result.Note != "exited" {
		t.Errorf("expected note 'exited', got %q", result.Note)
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

	chunkSender := func(context.Context, *agentv1.ExecChunk) error { return nil }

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
		{"stdout", "yes", "limit_exceeded", true, false},
		{"stderr", "yes >&2", "limit_exceeded", false, true},
		{"exact shared limit", "printf ab; printf cd >&2", "exited", false, false},
		{"extra byte after full chunk", "printf abcd; sleep 0.1; printf e", "limit_exceeded", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &agentv1.ExecRequest{Command: "sh", Args: []string{"-c", tc.command}, TimeoutSec: 2, MaxOutputBytes: 4}
			var stdout, stderr uint64
			result, err := New(slog.Default()).Execute(t.Context(), req, func(_ context.Context, ch *agentv1.ExecChunk) error {
				if ch.Stream == agentv1.ExecStream_STDOUT {
					stdout += uint64(len(ch.Data))
				} else {
					stderr += uint64(len(ch.Data))
				}
				return nil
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

	chunkSender := func(context.Context, *agentv1.ExecChunk) error { return nil }

	result, err := executor.Execute(context.Background(), req, chunkSender)

	if err != nil {
		t.Fatalf("execution failed: %v", err)
	}

	if result.ExitCode != 42 {
		t.Errorf("expected exit code 42, got %d", result.ExitCode)
	}

	if result.Note != "exited" {
		t.Errorf("expected note 'exited', got %q", result.Note)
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
	chunkSender := func(_ context.Context, chunk *agentv1.ExecChunk) error {
		if chunk.Stream == agentv1.ExecStream_STDOUT {
			output = append(output, chunk.Data...)
		}
		return nil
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
	chunkSender := func(_ context.Context, chunk *agentv1.ExecChunk) error {
		if chunk.Stream == agentv1.ExecStream_STDERR {
			stderrChunks = append(stderrChunks, chunk)
		}
		return nil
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

func TestSignalTerminationHasNoExitCode(t *testing.T) {
	req := &agentv1.ExecRequest{RequestId: "signal", Command: "sh", Args: []string{"-c", "kill -TERM $$"}, TimeoutSec: 5, MaxOutputBytes: 1024}
	result, err := New(slog.Default()).Execute(t.Context(), req, func(context.Context, *agentv1.ExecChunk) error { return nil })
	if err != nil || result.Note != "error" || result.ExitCode != -1 {
		t.Fatalf("unexpected signal outcome %+v, %v", result, err)
	}
}
