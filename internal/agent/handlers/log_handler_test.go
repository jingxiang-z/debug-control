package handlers

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jingxiang-z/debug-control/internal/agent/logs"
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
)

// setupLogHandlerTest creates a log handler for testing
// Phase 1 refactoring: Policy cache removed, agents trust control plane authorization.
func setupLogHandlerTest(t *testing.T) (*LogHandler, chan *agentv1.LinkMsg) {
	sendCh := make(chan *agentv1.LinkMsg, 100)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	handler := NewLogHandler(sendCh, logger)

	return handler, sendCh
}

// TestLogHandler_SuccessfulFileStream tests successful file log streaming
func TestLogHandler_SuccessfulFileStream(t *testing.T) {
	tmpDir := t.TempDir()
	handler, sendCh := setupLogHandlerTest(t)

	// Create test file
	testFile := filepath.Join(tmpDir, "test.log")
	content := "line 1\nline 2\nline 3\n"
	if err := os.WriteFile(testFile, []byte(content), 0644); err != nil {
		t.Fatalf("failed to create test file: %v", err)
	}

	// Create request
	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		MaxBytes:  1024 * 1024,
	}
	req.Source = &agentv1.LogReq_FilePath{FilePath: testFile}

	// Handle request
	err := handler.HandleLogReq(context.Background(), req)
	if err != nil {
		t.Fatalf("HandleLogReq failed: %v", err)
	}

	// Collect messages
	messages := collectMessages(t, sendCh, 5*time.Second)

	// Verify ACK
	ack := findAck(t, messages, "test-req-1")
	if !ack.Ok {
		t.Errorf("expected ACK, got NACK: %s", ack.Reason)
	}

	// Verify chunks
	chunks := findLogChunks(messages, "test-req-1")
	if len(chunks) == 0 {
		t.Fatal("expected log chunks")
	}

	// Verify trailer
	trailer := findLogTrailer(t, messages, "test-req-1")
	if trailer.EndedReason != "eof" {
		t.Errorf("expected ended_reason 'eof', got %q", trailer.EndedReason)
	}
	if trailer.BytesSent != uint64(len(content)) {
		t.Errorf("expected %d bytes sent, got %d", len(content), trailer.BytesSent)
	}
}

// TestLogHandler_MissingRequestID tests NACK for missing request ID
func TestLogHandler_MissingRequestID(t *testing.T) {
	handler, sendCh := setupLogHandlerTest(t)

	req := &agentv1.LogReq{
		RequestId: "", // Missing!
		MaxBytes:  1024 * 1024,
	}
	req.Source = &agentv1.LogReq_FilePath{FilePath: "/tmp/test.log"}

	err := handler.HandleLogReq(context.Background(), req)
	if err != nil {
		t.Fatalf("HandleLogReq failed: %v", err)
	}

	// Should send NACK
	select {
	case msg := <-sendCh:
		ack := msg.GetAck()
		if ack == nil {
			t.Fatal("expected ACK/NACK message")
		}
		if ack.Ok {
			t.Error("expected NACK for missing request ID")
		}
		if ack.Reason != "REQUEST_ID_MISSING" {
			t.Errorf("expected reason 'REQUEST_ID_MISSING', got %q", ack.Reason)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timeout waiting for NACK")
	}
}

// TestLogHandler_MissingSource tests NACK when source is missing
func TestLogHandler_MissingSource(t *testing.T) {
	handler, sendCh := setupLogHandlerTest(t)

	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		MaxBytes:  1024 * 1024,
		// No FilePath or JournalUnit
	}

	err := handler.HandleLogReq(context.Background(), req)
	if err != nil {
		t.Fatalf("HandleLogReq failed: %v", err)
	}

	// Should send NACK
	select {
	case msg := <-sendCh:
		ack := msg.GetAck()
		if ack == nil {
			t.Fatal("expected ACK/NACK message")
		}
		if ack.Ok {
			t.Error("expected NACK for missing source")
		}
		if ack.Reason != "SOURCE_MISSING" {
			t.Errorf("expected reason 'SOURCE_MISSING', got %q", ack.Reason)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timeout waiting for NACK")
	}
}

// TestLogHandler_AmbiguousSource tests NACK when both sources are specified
// Note: With protobuf oneof, it's not possible to set both fields at once,
// so this test would require manually crafting an invalid protobuf message.
// We skip this test as the protobuf design itself enforces mutual exclusivity.
func TestLogHandler_AmbiguousSource(t *testing.T) {
	t.Skip("Cannot test ambiguous source with oneof - protobuf enforces mutual exclusivity at compile time")
}

// TestLogHandler_DuplicateRequestID tests NACK for duplicate request IDs
func TestLogHandler_DuplicateRequestID(t *testing.T) {
	tmpDir := t.TempDir()
	handler, sendCh := setupLogHandlerTest(t)

	// Create test file with follow mode to keep it active
	testFile := filepath.Join(tmpDir, "test.log")
	content := "line 1\nline 2\nline 3\n"
	if err := os.WriteFile(testFile, []byte(content), 0644); err != nil {
		t.Fatalf("failed to create test file: %v", err)
	}

	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		Follow:    true, // Keep stream open to test duplicate
		MaxBytes:  1024 * 1024,
	}
	req.Source = &agentv1.LogReq_FilePath{FilePath: testFile}

	// Start first request
	err := handler.HandleLogReq(context.Background(), req)
	if err != nil {
		t.Fatalf("first HandleLogReq failed: %v", err)
	}

	// Wait for ACK
	select {
	case msg := <-sendCh:
		ack := msg.GetAck()
		if ack == nil || !ack.Ok {
			t.Fatal("expected ACK for first request")
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timeout waiting for first ACK")
	}

	// Try to start duplicate request with same ID
	err = handler.HandleLogReq(context.Background(), req)
	if err != nil {
		t.Fatalf("second HandleLogReq failed: %v", err)
	}

	// Should send NACK for duplicate
	select {
	case msg := <-sendCh:
		// Skip any log chunks from first request
		if msg.GetLogChunk() != nil {
			msg = <-sendCh
		}
		ack := msg.GetAck()
		if ack == nil {
			t.Fatal("expected ACK/NACK message")
		}
		if ack.Ok {
			t.Error("expected NACK for duplicate request ID")
		}
		if ack.Reason != "DUPLICATE_REQUEST_ID" {
			t.Errorf("expected reason 'DUPLICATE_REQUEST_ID', got %q", ack.Reason)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for NACK")
	}

	// Clean up: cancel the first request (still in follow mode)
	err = handler.CancelLog("test-req-1")
	if err != nil {
		t.Fatalf("CancelLog failed: %v", err)
	}

	// Drain all remaining messages including trailer
	// The log stream might have already sent chunks and trailer
	timeout := time.After(2 * time.Second)
	gotTrailer := false
	for !gotTrailer {
		select {
		case msg := <-sendCh:
			if msg.GetLogTrailer() != nil {
				gotTrailer = true
			}
			// Keep draining chunks
		case <-timeout:
			// If we timeout, the goroutine might have already completed
			// This can happen if the file watcher setup failed early
			t.Logf("Warning: did not receive trailer in cleanup (watcher may have failed)")
			return
		}
	}
}

// TestLogHandler_CancelLog tests cancelling an active log stream
func TestLogHandler_CancelLog(t *testing.T) {
	tmpDir := t.TempDir()
	handler, sendCh := setupLogHandlerTest(t)
	stub := newStubFileTailer()
	handler.fileTailer = stub

	// Create test file with follow mode to keep stream active
	testFile := filepath.Join(tmpDir, "test.log")
	content := "line 1\nline 2\nline 3\n"
	if err := os.WriteFile(testFile, []byte(content), 0644); err != nil {
		t.Fatalf("failed to create test file: %v", err)
	}

	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		Follow:    true, // Keep stream open for cancellation test
		MaxBytes:  1024 * 1024,
	}
	req.Source = &agentv1.LogReq_FilePath{FilePath: testFile}

	// Start streaming
	err := handler.HandleLogReq(context.Background(), req)
	if err != nil {
		t.Fatalf("HandleLogReq failed: %v", err)
	}

	// Wait for ACK
	var gotAck bool
	select {
	case msg := <-sendCh:
		ack := msg.GetAck()
		if ack == nil || !ack.Ok {
			t.Fatal("expected ACK")
		}
		gotAck = true
	case <-time.After(1 * time.Second):
		t.Fatal("timeout waiting for ACK")
	}
	// Wait for stub tailer to start before canceling
	select {
	case <-stub.started:
	case <-time.After(1 * time.Second):
		t.Fatal("stub tailer never started")
	}

	// Now cancel the stream
	err = handler.CancelLog("test-req-1")
	if err != nil {
		t.Fatalf("CancelLog failed: %v", err)
	}

	// Wait for trailer - it should arrive shortly after cancellation
	var trailer *commonv1.LogTrailer
	timeout := time.After(3 * time.Second)
	messageCount := 0
	for trailer == nil {
		select {
		case msg, ok := <-sendCh:
			if !ok {
				t.Fatal("send channel closed before trailer received")
			}
			messageCount++
			t.Logf("Received message %d after cancel: ACK=%v, Chunk=%v, Trailer=%v",
				messageCount, msg.GetAck() != nil, msg.GetLogChunk() != nil, msg.GetLogTrailer() != nil)
			if msg.GetLogTrailer() != nil {
				trailer = msg.GetLogTrailer()
			}
			// Skip any remaining chunks
		case <-timeout:
			t.Fatalf("timeout waiting for trailer after cancellation (received %d messages)", messageCount)
		}
	}

	if !gotAck {
		t.Fatal("never received ACK")
	}

	if trailer.RequestId != "test-req-1" {
		t.Errorf("trailer has wrong request_id: expected %q, got %q", "test-req-1", trailer.RequestId)
	}

	// Should have "canceled" reason, or "error" if file watch setup failed
	if trailer.EndedReason != "canceled" && trailer.EndedReason != "error" {
		t.Errorf("expected ended_reason 'canceled' or 'error', got %q", trailer.EndedReason)
	}
	t.Logf("Test completed successfully with ended_reason=%q", trailer.EndedReason)
}

// TestLogHandler_CancelNonExistent tests cancelling non-existent stream
func TestLogHandler_CancelNonExistent(t *testing.T) {
	handler, _ := setupLogHandlerTest(t)

	err := handler.CancelLog("non-existent-id")
	if err == nil {
		t.Error("expected error when cancelling non-existent stream")
	}
}

// Helper functions

func collectMessages(t *testing.T, ch chan *agentv1.LinkMsg, timeout time.Duration) []*agentv1.LinkMsg {
	var messages []*agentv1.LinkMsg
	deadline := time.After(timeout)

	for {
		select {
		case msg := <-ch:
			messages = append(messages, msg)
			// Check if we got a trailer (end of stream)
			if msg.GetLogTrailer() != nil {
				return messages
			}
		case <-deadline:
			return messages
		}
	}
}

type stubFileTailer struct {
	started chan struct{}
}

func newStubFileTailer() *stubFileTailer {
	return &stubFileTailer{
		started: make(chan struct{}),
	}
}

func (s *stubFileTailer) TailFile(ctx context.Context, req *agentv1.LogReq, chunkSender func(*commonv1.LogChunk)) (*logs.LogResult, error) {
	close(s.started)
	<-ctx.Done()
	now := time.Now().UnixMilli()
	return &logs.LogResult{
		RequestID:   req.GetRequestId(),
		EndedReason: "canceled",
		StartUnixMs: now,
		EndUnixMs:   now,
	}, ctx.Err()
}

func findAck(t *testing.T, messages []*agentv1.LinkMsg, requestID string) *commonv1.Ack {
	for _, msg := range messages {
		if ack := msg.GetAck(); ack != nil && ack.RequestId == requestID {
			return ack
		}
	}
	t.Fatalf("ACK not found for request %s", requestID)
	return nil
}

func findLogChunks(messages []*agentv1.LinkMsg, requestID string) []*commonv1.LogChunk {
	var chunks []*commonv1.LogChunk
	for _, msg := range messages {
		if chunk := msg.GetLogChunk(); chunk != nil && chunk.RequestId == requestID {
			chunks = append(chunks, chunk)
		}
	}
	return chunks
}

func findLogTrailer(t *testing.T, messages []*agentv1.LinkMsg, requestID string) *commonv1.LogTrailer {
	for _, msg := range messages {
		if trailer := msg.GetLogTrailer(); trailer != nil && trailer.RequestId == requestID {
			return trailer
		}
	}
	t.Fatalf("LogTrailer not found for request %s", requestID)
	return nil
}
