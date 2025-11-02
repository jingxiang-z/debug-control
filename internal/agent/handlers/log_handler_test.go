package handlers

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jingxiang-z/debug-control/internal/agent/policy"
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
)

// setupLogHandlerTest creates a log handler for testing
func setupLogHandlerTest(t *testing.T, allowGlobs []string) (*LogHandler, chan *agentv1.LinkMsg, *policy.Cache) {
	cache := policy.NewCache()
	pol := &agentv1.PolicyUpdate{
		Revision:      "test-v1",
		AllowLogGlobs: allowGlobs,
	}
	if err := cache.Update(pol); err != nil {
		t.Fatalf("failed to update policy: %v", err)
	}

	sendCh := make(chan *agentv1.LinkMsg, 100)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	handler := NewLogHandler(sendCh, cache, logger)

	return handler, sendCh, cache
}

// TestLogHandler_SuccessfulFileStream tests successful file log streaming
func TestLogHandler_SuccessfulFileStream(t *testing.T) {
	tmpDir := t.TempDir()
	handler, sendCh, _ := setupLogHandlerTest(t, []string{filepath.Join(tmpDir, "*")})

	// Create test file
	testFile := filepath.Join(tmpDir, "test.log")
	content := "line 1\nline 2\nline 3\n"
	if err := os.WriteFile(testFile, []byte(content), 0644); err != nil {
		t.Fatalf("failed to create test file: %v", err)
	}

	// Create request
	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		Source:    &agentv1.LogReq_FilePath{FilePath: testFile},
	}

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
	tmpDir := t.TempDir()
	handler, sendCh, _ := setupLogHandlerTest(t, []string{filepath.Join(tmpDir, "*")})

	req := &agentv1.LogReq{
		RequestId: "", // Missing!
		Source:    &agentv1.LogReq_FilePath{FilePath: "/tmp/test.log"},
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
	handler, sendCh, _ := setupLogHandlerTest(t, []string{"*"})

	req := &agentv1.LogReq{
		RequestId: "test-req-1",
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
	handler, sendCh, _ := setupLogHandlerTest(t, []string{filepath.Join(tmpDir, "*")})

	// Create test file with follow mode to keep it active
	testFile := filepath.Join(tmpDir, "test.log")
	content := "line 1\nline 2\nline 3\n"
	if err := os.WriteFile(testFile, []byte(content), 0644); err != nil {
		t.Fatalf("failed to create test file: %v", err)
	}

	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		Source:    &agentv1.LogReq_FilePath{FilePath: testFile},
		Follow:    true, // Keep stream open to test duplicate
	}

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
	handler.CancelLog("test-req-1")
}

// TestLogHandler_CancelLog tests cancelling an active log stream
func TestLogHandler_CancelLog(t *testing.T) {
	tmpDir := t.TempDir()
	handler, sendCh, _ := setupLogHandlerTest(t, []string{filepath.Join(tmpDir, "*")})

	// Create test file with follow mode to keep stream active
	testFile := filepath.Join(tmpDir, "test.log")
	content := "line 1\nline 2\nline 3\n"
	if err := os.WriteFile(testFile, []byte(content), 0644); err != nil {
		t.Fatalf("failed to create test file: %v", err)
	}

	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		Source:    &agentv1.LogReq_FilePath{FilePath: testFile},
		Follow:    true, // Keep stream open for cancellation test
	}

	// Start streaming
	err := handler.HandleLogReq(context.Background(), req)
	if err != nil {
		t.Fatalf("HandleLogReq failed: %v", err)
	}

	// Wait for ACK
	select {
	case msg := <-sendCh:
		ack := msg.GetAck()
		if ack == nil || !ack.Ok {
			t.Fatal("expected ACK")
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timeout waiting for ACK")
	}

	// Cancel the stream
	time.Sleep(100 * time.Millisecond) // Let it start streaming
	err = handler.CancelLog("test-req-1")
	if err != nil {
		t.Fatalf("CancelLog failed: %v", err)
	}

	// Collect remaining messages
	messages := collectMessages(t, sendCh, 2*time.Second)

	// Should have trailer with "canceled" reason
	trailer := findLogTrailer(t, messages, "test-req-1")
	if trailer.EndedReason != "canceled" {
		t.Errorf("expected ended_reason 'canceled', got %q", trailer.EndedReason)
	}
}

// TestLogHandler_CancelNonExistent tests cancelling non-existent stream
func TestLogHandler_CancelNonExistent(t *testing.T) {
	handler, _, _ := setupLogHandlerTest(t, []string{"*"})

	err := handler.CancelLog("non-existent-id")
	if err == nil {
		t.Error("expected error when cancelling non-existent stream")
	}
}

// TestLogHandler_PolicyDenied tests that policy-denied files return appropriate trailer
func TestLogHandler_PolicyDenied(t *testing.T) {
	handler, sendCh, _ := setupLogHandlerTest(t, []string{"/var/log/*"}) // Only allow /var/log

	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		Source:    &agentv1.LogReq_FilePath{FilePath: "/tmp/test.log"}, // Not allowed!
	}

	err := handler.HandleLogReq(context.Background(), req)
	if err != nil {
		t.Fatalf("HandleLogReq failed: %v", err)
	}

	// Collect messages
	messages := collectMessages(t, sendCh, 2*time.Second)

	// Should have ACK
	ack := findAck(t, messages, "test-req-1")
	if !ack.Ok {
		t.Fatal("expected ACK (policy check happens after ACK)")
	}

	// Should have trailer with "denied" reason
	trailer := findLogTrailer(t, messages, "test-req-1")
	if trailer.EndedReason != "denied" {
		t.Errorf("expected ended_reason 'denied', got %q", trailer.EndedReason)
	}

	// Should have policy revision
	if trailer.PolicyRev == "" {
		t.Error("expected policy revision in trailer")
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
