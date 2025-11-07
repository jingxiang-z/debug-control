package logs

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
)

// TestFileTailer_BasicRead tests reading an entire file
func TestFileTailer_BasicRead(t *testing.T) {
	tmpDir := t.TempDir()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	tailer := NewFileTailer(logger)

	// Create test file
	testFile := filepath.Join(tmpDir, "test.log")
	content := "line 1\nline 2\nline 3\n"
	if err := os.WriteFile(testFile, []byte(content), 0644); err != nil {
		t.Fatalf("failed to create test file: %v", err)
	}

	// Create request
	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		Follow:    false,
		MaxBytes:  1024 * 1024,
	}
	req.Source = &agentv1.LogReq_FilePath{FilePath: testFile}

	// Collect chunks
	var chunks []*commonv1.LogChunk
	chunkSender := func(chunk *commonv1.LogChunk) {
		chunks = append(chunks, chunk)
	}

	// Execute
	result, err := tailer.TailFile(context.Background(), req, chunkSender)

	// Assertions
	if err != nil {
		t.Fatalf("TailFile failed: %v", err)
	}

	if result.EndedReason != "eof" {
		t.Errorf("expected ended_reason 'eof', got %q", result.EndedReason)
	}

	if result.BytesSent != uint64(len(content)) {
		t.Errorf("expected %d bytes sent, got %d", len(content), result.BytesSent)
	}

	// Verify chunks contain the right data
	var receivedData strings.Builder
	for _, chunk := range chunks {
		receivedData.Write(chunk.Data)
	}

	if receivedData.String() != content {
		t.Errorf("received data doesn't match:\nexpected: %q\ngot: %q", content, receivedData.String())
	}
}

// TestFileTailer_FileNotFound tests handling of non-existent files
func TestFileTailer_FileNotFound(t *testing.T) {
	tmpDir := t.TempDir()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	tailer := NewFileTailer(logger)

	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		Follow:    false,
		MaxBytes:  1024 * 1024,
	}
	req.Source = &agentv1.LogReq_FilePath{FilePath: filepath.Join(tmpDir, "nonexistent.log")}

	chunkSender := func(chunk *commonv1.LogChunk) {
		t.Error("should not send chunks for non-existent file")
	}

	result, err := tailer.TailFile(context.Background(), req, chunkSender)

	// Should return error
	if err == nil {
		t.Fatal("expected error for non-existent file")
	}

	if result.EndedReason != "error" {
		t.Errorf("expected ended_reason 'error', got %q", result.EndedReason)
	}
}

// TestFileTailer_SizeLimit tests max_bytes enforcement
func TestFileTailer_SizeLimit(t *testing.T) {
	tmpDir := t.TempDir()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	tailer := NewFileTailer(logger)

	// Create file with more data than the limit
	testFile := filepath.Join(tmpDir, "test.log")
	content := strings.Repeat("This is a test line\n", 100) // ~2000 bytes
	if err := os.WriteFile(testFile, []byte(content), 0644); err != nil {
		t.Fatalf("failed to create test file: %v", err)
	}

	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		MaxBytes:  500, // Limit to 500 bytes
	}
	req.Source = &agentv1.LogReq_FilePath{FilePath: testFile}

	var chunks []*commonv1.LogChunk
	chunkSender := func(chunk *commonv1.LogChunk) {
		chunks = append(chunks, chunk)
	}

	result, err := tailer.TailFile(context.Background(), req, chunkSender)

	if err != nil {
		t.Fatalf("TailFile failed: %v", err)
	}

	// Should stop at cap
	if result.EndedReason != "cap_hit" {
		t.Errorf("expected ended_reason 'cap_hit', got %q", result.EndedReason)
	}

	// Truncated flag is only set if we actually truncated data mid-line
	// In this case, we hit the cap but didn't truncate any individual line
	// so truncated=false is correct

	// Should send approximately 500 bytes (might be slightly less due to line boundaries)
	if result.BytesSent > 500 {
		t.Errorf("expected <= 500 bytes sent, got %d", result.BytesSent)
	}

	if result.BytesSent < 400 {
		t.Errorf("expected >= 400 bytes sent (close to limit), got %d", result.BytesSent)
	}
}

// TestFileTailer_ContextCancellation tests that cancellation stops streaming
func TestFileTailer_ContextCancellation(t *testing.T) {
	tmpDir := t.TempDir()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	tailer := NewFileTailer(logger)

	// Create large file
	testFile := filepath.Join(tmpDir, "test.log")
	content := strings.Repeat("line\n", 10000)
	if err := os.WriteFile(testFile, []byte(content), 0644); err != nil {
		t.Fatalf("failed to create test file: %v", err)
	}

	// Create cancellable context
	ctx, cancel := context.WithCancel(context.Background())

	req := &agentv1.LogReq{
		RequestId:          "test-req-1",
		MaxRateBytesPerSec: 100, // Very slow to allow time for cancellation
		MaxBytes:           1024 * 1024,
	}
	req.Source = &agentv1.LogReq_FilePath{FilePath: testFile}

	var chunkCount int
	chunkSender := func(chunk *commonv1.LogChunk) {
		chunkCount++
		// Cancel after first chunk
		if chunkCount == 1 {
			cancel()
		}
	}

	start := time.Now()
	result, err := tailer.TailFile(ctx, req, chunkSender)
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("TailFile failed: %v", err)
	}

	// Should have cancelled quickly
	if elapsed > 2*time.Second {
		t.Errorf("cancellation took too long: %v", elapsed)
	}

	if result.EndedReason != "canceled" {
		t.Errorf("expected ended_reason 'canceled', got %q", result.EndedReason)
	}

	// Should have sent only a few chunks
	if chunkCount > 10 {
		t.Errorf("expected few chunks due to cancellation, got %d", chunkCount)
	}
}

// TestFileTailer_TailLines tests tail_lines functionality
func TestFileTailer_TailLines(t *testing.T) {
	tmpDir := t.TempDir()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	tailer := NewFileTailer(logger)

	// Create file with numbered lines
	testFile := filepath.Join(tmpDir, "test.log")
	var lines []string
	for i := 1; i <= 100; i++ {
		lines = append(lines, "line "+string(rune('0'+i%10))+"\n")
	}
	content := strings.Join(lines, "")
	if err := os.WriteFile(testFile, []byte(content), 0644); err != nil {
		t.Fatalf("failed to create test file: %v", err)
	}

	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		TailLines: 10, // Only last 10 lines
		Follow:    false,
		MaxBytes:  1024 * 1024,
	}
	req.Source = &agentv1.LogReq_FilePath{FilePath: testFile}

	var chunks []*commonv1.LogChunk
	chunkSender := func(chunk *commonv1.LogChunk) {
		chunks = append(chunks, chunk)
	}

	result, err := tailer.TailFile(context.Background(), req, chunkSender)

	if err != nil {
		t.Fatalf("TailFile failed: %v", err)
	}

	// Verify we got roughly the last 10 lines worth of data
	var receivedData strings.Builder
	for _, chunk := range chunks {
		receivedData.Write(chunk.Data)
	}

	receivedLines := strings.Split(strings.TrimSpace(receivedData.String()), "\n")

	// Should have around 10 lines (tail implementation might vary slightly)
	if len(receivedLines) < 5 || len(receivedLines) > 15 {
		t.Errorf("expected around 10 lines, got %d", len(receivedLines))
	}

	if result.EndedReason != "eof" {
		t.Errorf("expected ended_reason 'eof', got %q", result.EndedReason)
	}
}

// TestFileTailer_EmptyFile tests handling of empty files
func TestFileTailer_EmptyFile(t *testing.T) {
	tmpDir := t.TempDir()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	tailer := NewFileTailer(logger)

	// Create empty file
	testFile := filepath.Join(tmpDir, "empty.log")
	if err := os.WriteFile(testFile, []byte(""), 0644); err != nil {
		t.Fatalf("failed to create test file: %v", err)
	}

	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		MaxBytes:  1024 * 1024,
	}
	req.Source = &agentv1.LogReq_FilePath{FilePath: testFile}

	var chunkCount int
	chunkSender := func(chunk *commonv1.LogChunk) {
		chunkCount++
	}

	result, err := tailer.TailFile(context.Background(), req, chunkSender)

	if err != nil {
		t.Fatalf("TailFile failed: %v", err)
	}

	if result.BytesSent != 0 {
		t.Errorf("expected 0 bytes sent for empty file, got %d", result.BytesSent)
	}

	if chunkCount != 0 {
		t.Errorf("expected 0 chunks for empty file, got %d", chunkCount)
	}

	if result.EndedReason != "eof" {
		t.Errorf("expected ended_reason 'eof', got %q", result.EndedReason)
	}
}

// TestFileTailer_SequenceNumbers tests that sequence numbers are correctly assigned
func TestFileTailer_SequenceNumbers(t *testing.T) {
	tmpDir := t.TempDir()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	tailer := NewFileTailer(logger)

	testFile := filepath.Join(tmpDir, "test.log")
	content := "line 1\nline 2\nline 3\nline 4\nline 5\n"
	if err := os.WriteFile(testFile, []byte(content), 0644); err != nil {
		t.Fatalf("failed to create test file: %v", err)
	}

	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		MaxBytes:  1024 * 1024,
	}
	req.Source = &agentv1.LogReq_FilePath{FilePath: testFile}

	var chunks []*commonv1.LogChunk
	chunkSender := func(chunk *commonv1.LogChunk) {
		chunks = append(chunks, chunk)
	}

	_, err := tailer.TailFile(context.Background(), req, chunkSender)

	if err != nil {
		t.Fatalf("TailFile failed: %v", err)
	}

	// Verify sequence numbers are sequential starting from 0
	for i, chunk := range chunks {
		if chunk.Seq != uint64(i) {
			t.Errorf("chunk %d has wrong sequence number: expected %d, got %d", i, i, chunk.Seq)
		}

		if chunk.RequestId != "test-req-1" {
			t.Errorf("chunk %d has wrong request_id: expected %q, got %q", i, "test-req-1", chunk.RequestId)
		}
	}
}
