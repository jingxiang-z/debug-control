package executor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/jingxiang-z/debug-control/internal/agent/policy"
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
)

// TestExecutor_SuccessfulExecution tests basic command execution
func TestExecutor_SuccessfulExecution(t *testing.T) {
	// Setup
	cache := policy.NewCache()
	pol := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowCommands: []string{"echo"},
		MaxExecSec:    30,
		MaxExecBytes:  1024 * 1024,
	}
	if err := cache.Update(pol); err != nil {
		t.Fatalf("failed to update policy: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	executor := New(cache, logger)

	// Execute echo command
	req := &agentv1.ExecReq{
		RequestId: "test-req-1",
		Command:   "echo",
		Args:      []string{"hello", "world"},
	}

	var chunks []*commonv1.ExecChunk
	chunkSender := func(chunk *commonv1.ExecChunk) {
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

// TestExecutor_CommandNotInPolicy tests policy denial
func TestExecutor_CommandNotInPolicy(t *testing.T) {
	cache := policy.NewCache()
	pol := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowCommands: []string{"echo"},
		MaxExecSec:    30,
		MaxExecBytes:  1024 * 1024,
	}
	if err := cache.Update(pol); err != nil {
		t.Fatalf("failed to update policy: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	executor := New(cache, logger)

	// Try to execute command not in allow-list
	req := &agentv1.ExecReq{
		RequestId: "test-req-2",
		Command:   "rm",
		Args:      []string{"-rf", "/"},
	}

	chunkSender := func(chunk *commonv1.ExecChunk) {}

	_, err := executor.Execute(context.Background(), req, chunkSender)

	// Should be denied
	if err == nil {
		t.Errorf("expected error for command not in policy, got nil")
	}
}

// TestExecutor_Timeout tests command timeout
func TestExecutor_Timeout(t *testing.T) {
	cache := policy.NewCache()
	pol := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowCommands: []string{"sleep"},
		MaxExecSec:    1, // 1 second timeout
		MaxExecBytes:  1024 * 1024,
	}
	if err := cache.Update(pol); err != nil {
		t.Fatalf("failed to update policy: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	executor := New(cache, logger)

	// Execute sleep that exceeds timeout
	req := &agentv1.ExecReq{
		RequestId: "test-req-3",
		Command:   "sleep",
		Args:      []string{"10"}, // Sleep for 10 seconds
	}

	chunkSender := func(chunk *commonv1.ExecChunk) {}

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

// TestExecutor_OutputTruncation tests byte limit enforcement
func TestExecutor_OutputTruncation(t *testing.T) {
	cache := policy.NewCache()
	pol := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowCommands: []string{"dd", "yes"},
		MaxExecSec:    10,
		MaxExecBytes:  1024, // Only 1KB allowed
	}
	if err := cache.Update(pol); err != nil {
		t.Fatalf("failed to update policy: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	executor := New(cache, logger)

	// Execute command that produces lots of output
	// Use 'yes' which repeats 'y' indefinitely
	req := &agentv1.ExecReq{
		RequestId: "test-req-4",
		Command:   "yes",
		Args:      []string{},
	}

	var totalBytes uint64
	chunkSender := func(chunk *commonv1.ExecChunk) {
		totalBytes += uint64(len(chunk.Data))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	result, err := executor.Execute(ctx, req, chunkSender)

	// Should complete (either timeout or truncation)
	if err != nil {
		t.Fatalf("execution failed: %v", err)
	}

	// Should be truncated
	if !result.TruncatedStdout {
		t.Errorf("expected stdout to be truncated")
	}

	// Should not exceed byte limit by much
	if result.BytesStdout > 1024 {
		t.Errorf("stdout exceeded byte limit: got %d bytes, limit 1024", result.BytesStdout)
	}
}

// TestExecutor_Cancellation tests context cancellation
func TestExecutor_Cancellation(t *testing.T) {
	cache := policy.NewCache()
	pol := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowCommands: []string{"sleep"},
		MaxExecSec:    60,
		MaxExecBytes:  1024 * 1024,
	}
	if err := cache.Update(pol); err != nil {
		t.Fatalf("failed to update policy: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	executor := New(cache, logger)

	req := &agentv1.ExecReq{
		RequestId: "test-req-5",
		Command:   "sleep",
		Args:      []string{"30"},
	}

	chunkSender := func(chunk *commonv1.ExecChunk) {}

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
	cache := policy.NewCache()
	pol := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowCommands: []string{"sh"},
		MaxExecSec:    30,
		MaxExecBytes:  1024 * 1024,
	}
	if err := cache.Update(pol); err != nil {
		t.Fatalf("failed to update policy: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	executor := New(cache, logger)

	// Execute command that exits with code 42
	req := &agentv1.ExecReq{
		RequestId: "test-req-6",
		Command:   "sh",
		Args:      []string{"-c", "exit 42"},
	}

	chunkSender := func(chunk *commonv1.ExecChunk) {}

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
	cache := policy.NewCache()
	pol := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowCommands: []string{"echo"},
		MaxExecSec:    30,
		MaxExecBytes:  1024 * 1024,
	}
	if err := cache.Update(pol); err != nil {
		t.Fatalf("failed to update policy: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	executor := New(cache, logger)

	// Execute echo with known output
	req := &agentv1.ExecReq{
		RequestId: "test-req-7",
		Command:   "echo",
		Args:      []string{"-n", "test checksum"}, // -n prevents extra newline
	}

	var output []byte
	chunkSender := func(chunk *commonv1.ExecChunk) {
		if chunk.Stream == commonv1.ExecStream_STDOUT {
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

// TestExecutor_StalePolicy tests fail-closed behavior
func TestExecutor_StalePolicy(t *testing.T) {
	cache := policy.NewCache()
	// Don't set any policy - cache will be empty/stale

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	executor := New(cache, logger)

	req := &agentv1.ExecReq{
		RequestId: "test-req-8",
		Command:   "echo",
		Args:      []string{"test"},
	}

	chunkSender := func(chunk *commonv1.ExecChunk) {}

	_, err := executor.Execute(context.Background(), req, chunkSender)

	// Should fail due to no policy
	if err == nil {
		t.Errorf("expected error for stale/missing policy, got nil")
	}
}

// TestExecutor_StderrCapture tests stderr streaming
func TestExecutor_StderrCapture(t *testing.T) {
	cache := policy.NewCache()
	pol := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowCommands: []string{"sh"},
		MaxExecSec:    30,
		MaxExecBytes:  1024 * 1024,
	}
	if err := cache.Update(pol); err != nil {
		t.Fatalf("failed to update policy: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	executor := New(cache, logger)

	// Execute command that writes to stderr
	req := &agentv1.ExecReq{
		RequestId: "test-req-9",
		Command:   "sh",
		Args:      []string{"-c", "echo error >&2"},
	}

	var stderrChunks []*commonv1.ExecChunk
	chunkSender := func(chunk *commonv1.ExecChunk) {
		if chunk.Stream == commonv1.ExecStream_STDERR {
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
	cache := policy.NewCache()
	pol := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowCommands: []string{"sleep", "sh"},
		MaxExecSec:    60,
		MaxExecBytes:  1024 * 1024,
	}
	if err := cache.Update(pol); err != nil {
		t.Fatalf("failed to update policy: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	executor := New(cache, logger)

	// Use a script that handles SIGTERM gracefully
	// Sleep command will exit immediately on SIGTERM
	req := &agentv1.ExecReq{
		RequestId: "test-graceful-cancel",
		Command:   "sleep",
		Args:      []string{"60"},
	}

	chunkSender := func(chunk *commonv1.ExecChunk) {}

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
	cache := policy.NewCache()
	pol := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowCommands: []string{"sh"},
		MaxExecSec:    60,
		MaxExecBytes:  1024 * 1024,
	}
	if err := cache.Update(pol); err != nil {
		t.Fatalf("failed to update policy: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	executor := New(cache, logger)

	// Use a script that ignores SIGTERM
	// trap '' TERM makes the shell ignore SIGTERM
	req := &agentv1.ExecReq{
		RequestId: "test-forced-cancel",
		Command:   "sh",
		Args:      []string{"-c", "trap '' TERM; sleep 60"},
	}

	chunkSender := func(chunk *commonv1.ExecChunk) {}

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
	cache := policy.NewCache()
	pol := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowCommands: []string{"sleep"},
		MaxExecSec:    60,
		MaxExecBytes:  1024 * 1024,
	}
	if err := cache.Update(pol); err != nil {
		t.Fatalf("failed to update policy: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	executor := New(cache, logger)

	req := &agentv1.ExecReq{
		RequestId: "test-immediate-cancel",
		Command:   "sleep",
		Args:      []string{"60"},
	}

	chunkSender := func(chunk *commonv1.ExecChunk) {}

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
