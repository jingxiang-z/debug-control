package executor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"strings"
	"testing"
	"time"

	aglimiter "github.com/jingxiang-z/sreplane/internal/agent/limiter"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

// TestStreamOutput_BasicStreaming tests normal streaming
func TestStreamOutput_BasicStreaming(t *testing.T) {
	data := "Hello, World!"
	reader := strings.NewReader(data)

	var chunks []*agentv1.ExecChunk
	chunkSender := func(_ context.Context, chunk *agentv1.ExecChunk) error {
		chunks = append(chunks, chunk)
		return nil
	}

	totalBytes, sha256Hex, truncated, err := streamOutput(
		context.Background(),
		reader,
		"test-req-1",
		agentv1.ExecStream_STDOUT,
		nil, // No byte limit
		chunkSender,
		func() {},
	)

	// Assertions
	if err != nil {
		t.Fatalf("streaming failed: %v", err)
	}

	if totalBytes != uint64(len(data)) {
		t.Errorf("expected %d bytes, got %d", len(data), totalBytes)
	}

	if truncated {
		t.Errorf("expected no truncation")
	}

	// Verify chunks were sent
	if len(chunks) == 0 {
		t.Errorf("expected chunks to be sent")
	}

	// Verify checksum
	hasher := sha256.New()
	hasher.Write([]byte(data))
	expectedChecksum := hex.EncodeToString(hasher.Sum(nil))

	if sha256Hex != expectedChecksum {
		t.Errorf("checksum mismatch:\nexpected: %s\ngot:      %s", expectedChecksum, sha256Hex)
	}

	// Verify all chunks have correct request ID and stream
	for i, chunk := range chunks {
		if chunk.RequestId != "test-req-1" {
			t.Errorf("chunk %d: wrong request ID: %s", i, chunk.RequestId)
		}
		if chunk.Stream != agentv1.ExecStream_STDOUT {
			t.Errorf("chunk %d: wrong stream: %v", i, chunk.Stream)
		}
	}
}

// TestStreamOutput_ByteLimit tests truncation at byte limit
func TestStreamOutput_ByteLimit(t *testing.T) {
	// Create 1KB of data
	data := strings.Repeat("A", 1024)
	reader := strings.NewReader(data)

	var chunks []*agentv1.ExecChunk
	chunkSender := func(_ context.Context, chunk *agentv1.ExecChunk) error {
		chunks = append(chunks, chunk)
		return nil
	}

	sizeLimiter := aglimiter.NewSizeLimiter(512)

	totalBytes, _, truncated, err := streamOutput(
		context.Background(),
		reader,
		"test-req-2",
		agentv1.ExecStream_STDOUT,
		sizeLimiter,
		chunkSender,
		func() {},
	)

	if err != nil {
		t.Fatalf("streaming failed: %v", err)
	}

	if totalBytes != 512 {
		t.Errorf("expected 512 bytes, got %d", totalBytes)
	}

	if !truncated {
		t.Errorf("expected truncation")
	}

	// Verify total data in chunks equals byte limit
	var totalInChunks uint64
	for _, chunk := range chunks {
		totalInChunks += uint64(len(chunk.Data))
	}

	if totalInChunks != 512 {
		t.Errorf("expected 512 bytes in chunks, got %d", totalInChunks)
	}
}

func TestStreamOutput_SharedLimiter(t *testing.T) {
	sizeLimiter := aglimiter.NewSizeLimiter(100)

	stdoutData := strings.Repeat("A", 80)
	stderrData := strings.Repeat("B", 80)

	stdoutReader := strings.NewReader(stdoutData)
	stderrReader := strings.NewReader(stderrData)

	var stdoutBuilder strings.Builder
	chunkStdout := func(_ context.Context, chunk *agentv1.ExecChunk) error {
		stdoutBuilder.Write(chunk.Data)
		return nil
	}

	var stderrBuilder strings.Builder
	chunkStderr := func(_ context.Context, chunk *agentv1.ExecChunk) error {
		stderrBuilder.Write(chunk.Data)
		return nil
	}

	totalStdout, _, truncatedStdout, err := streamOutput(
		context.Background(),
		stdoutReader,
		"shared-req",
		agentv1.ExecStream_STDOUT,
		sizeLimiter,
		chunkStdout,
		func() {},
	)
	if err != nil {
		t.Fatalf("stdout stream failed: %v", err)
	}
	if truncatedStdout {
		t.Fatalf("stdout should not be truncated")
	}

	totalStderr, _, truncatedStderr, err := streamOutput(
		context.Background(),
		stderrReader,
		"shared-req",
		agentv1.ExecStream_STDERR,
		sizeLimiter,
		chunkStderr,
		func() {},
	)
	if err != nil {
		t.Fatalf("stderr stream failed: %v", err)
	}
	if !truncatedStderr {
		t.Fatalf("stderr should be truncated once shared limit is hit")
	}

	if totalStdout != 80 {
		t.Fatalf("expected 80 stdout bytes, got %d", totalStdout)
	}
	if totalStderr != 20 {
		t.Fatalf("expected remaining 20 bytes for stderr, got %d", totalStderr)
	}

	if stdoutBuilder.String() != stdoutData {
		t.Fatalf("stdout data mismatch")
	}
	if stderrBuilder.String() != strings.Repeat("B", 20) {
		t.Fatalf("stderr data mismatch, got %q", stderrBuilder.String())
	}
}

// TestStreamOutput_SequenceNumbers tests sequence number tracking
func TestStreamOutput_SequenceNumbers(t *testing.T) {
	data := strings.Repeat("X", 100*1024) // 100 KB to get multiple chunks
	reader := strings.NewReader(data)

	var chunks []*agentv1.ExecChunk
	chunkSender := func(_ context.Context, chunk *agentv1.ExecChunk) error {
		chunks = append(chunks, chunk)
		return nil
	}

	_, _, _, err := streamOutput(
		context.Background(),
		reader,
		"test-req-3",
		agentv1.ExecStream_STDERR,
		nil,
		chunkSender,
		func() {},
	)

	if err != nil {
		t.Fatalf("streaming failed: %v", err)
	}

	// Verify sequence numbers are consecutive starting from 0
	for i, chunk := range chunks {
		if chunk.Seq != uint64(i) {
			t.Errorf("chunk %d: expected seq %d, got %d", i, i, chunk.Seq)
		}
	}
}

// TestStreamOutput_ContextCancellation tests cancellation handling
func TestStreamOutput_ContextCancellation(t *testing.T) {
	// Create a slow reader that simulates streaming data
	slowReader := &slowReader{
		data:  bytes.Repeat([]byte("data"), 10000),
		delay: 10 * time.Millisecond,
	}

	var chunks []*agentv1.ExecChunk
	chunkSender := func(_ context.Context, chunk *agentv1.ExecChunk) error {
		chunks = append(chunks, chunk)
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())

	// Cancel after 50ms
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	_, _, _, err := streamOutput(
		ctx,
		slowReader,
		"test-req-4",
		agentv1.ExecStream_STDOUT,
		nil,
		chunkSender,
		func() {},
	)

	// Should return context error
	if err != context.Canceled {
		t.Errorf("expected context.Canceled error, got: %v", err)
	}
}

// TestStreamOutput_EmptyStream tests empty input
func TestStreamOutput_EmptyStream(t *testing.T) {
	reader := strings.NewReader("")

	var chunks []*agentv1.ExecChunk
	chunkSender := func(_ context.Context, chunk *agentv1.ExecChunk) error {
		chunks = append(chunks, chunk)
		return nil
	}

	totalBytes, sha256Hex, truncated, err := streamOutput(
		context.Background(),
		reader,
		"test-req-5",
		agentv1.ExecStream_STDOUT,
		nil,
		chunkSender,
		func() {},
	)

	if err != nil {
		t.Fatalf("streaming failed: %v", err)
	}

	if totalBytes != 0 {
		t.Errorf("expected 0 bytes, got %d", totalBytes)
	}

	if truncated {
		t.Errorf("expected no truncation")
	}

	// Empty data should still have a valid SHA-256
	hasher := sha256.New()
	expectedChecksum := hex.EncodeToString(hasher.Sum(nil))

	if sha256Hex != expectedChecksum {
		t.Errorf("checksum mismatch for empty data")
	}

	if len(chunks) != 0 {
		t.Errorf("expected no chunks for empty stream, got %d", len(chunks))
	}
}

// TestStreamOutput_LargeData tests handling of large data streams
func TestStreamOutput_LargeData(t *testing.T) {
	// Create 1MB of data
	data := bytes.Repeat([]byte("LargeDataTest"), 80000)
	reader := bytes.NewReader(data)

	var chunks []*agentv1.ExecChunk

	chunkSender := func(_ context.Context, chunk *agentv1.ExecChunk) error {
		chunks = append(chunks, chunk)
		return nil
	}

	totalBytes, sha256Hex, truncated, err := streamOutput(
		context.Background(),
		reader,
		"test-req-6",
		agentv1.ExecStream_STDOUT,
		nil,
		chunkSender,
		func() {},
	)

	if err != nil {
		t.Fatalf("streaming failed: %v", err)
	}

	if totalBytes != uint64(len(data)) {
		t.Errorf("expected %d bytes, got %d", len(data), totalBytes)
	}

	if truncated {
		t.Errorf("expected no truncation")
	}

	// The gRPC writer can consume queued chunks after the reader has finished.
	var totalChunkData []byte
	for _, chunk := range chunks {
		totalChunkData = append(totalChunkData, chunk.Data...)
	}
	if !bytes.Equal(totalChunkData, data) {
		t.Errorf("reassembled data doesn't match original")
	}

	// Verify checksum
	hasher := sha256.New()
	hasher.Write(data)
	expectedChecksum := hex.EncodeToString(hasher.Sum(nil))

	if sha256Hex != expectedChecksum {
		t.Errorf("checksum mismatch for large data")
	}
}

// slowReader simulates a slow streaming source
type slowReader struct {
	data  []byte
	pos   int
	delay time.Duration
}

func (r *slowReader) Read(p []byte) (n int, err error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}

	// Simulate slow reading
	time.Sleep(r.delay)

	// Read a small amount at a time
	chunkSize := 100
	if len(p) < chunkSize {
		chunkSize = len(p)
	}
	if r.pos+chunkSize > len(r.data) {
		chunkSize = len(r.data) - r.pos
	}

	n = copy(p, r.data[r.pos:r.pos+chunkSize])
	r.pos += n

	return n, nil
}
