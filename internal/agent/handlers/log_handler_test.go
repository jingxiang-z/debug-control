package handlers

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jingxiang-z/sreplane/internal/agent/logs"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

// setupLogHandlerTest creates a log handler for testing
func setupLogHandlerTest(t *testing.T) (*Operations, chan *agentv1.LinkMsg) {
	sendCh := make(chan *agentv1.LinkMsg, 100)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	handler := New(sendCh, logger, nil)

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
	req := &agentv1.LogRequest{
		RequestId: "test-req-1",
		MaxBytes:  1024 * 1024,
	}
	req.Source = &agentv1.LogRequest_FilePath{FilePath: testFile}

	// Handle request
	err := handler.HandleLogRequest(context.Background(), req)
	if err != nil {
		t.Fatalf("HandleLogRequest failed: %v", err)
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

	// Verify outcome
	outcome := findLogResult(t, messages, "test-req-1")
	if outcome.EndedReason != "eof" {
		t.Errorf("expected ended_reason 'eof', got %q", outcome.EndedReason)
	}
	if outcome.BytesSent != uint64(len(content)) {
		t.Errorf("expected %d bytes sent, got %d", len(content), outcome.BytesSent)
	}
}

// TestLogHandler_MissingRequestID tests NACK for missing request ID
func TestLogHandler_MissingRequestID(t *testing.T) {
	handler, sendCh := setupLogHandlerTest(t)

	req := &agentv1.LogRequest{
		RequestId: "", // Missing!
		MaxBytes:  1024 * 1024,
	}
	req.Source = &agentv1.LogRequest_FilePath{FilePath: "/tmp/test.log"}

	err := handler.HandleLogRequest(context.Background(), req)
	if err != nil {
		t.Fatalf("HandleLogRequest failed: %v", err)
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

	req := &agentv1.LogRequest{
		RequestId: "test-req-1",
		MaxBytes:  1024 * 1024,
		// No FilePath or JournalUnit
	}

	err := handler.HandleLogRequest(context.Background(), req)
	if err != nil {
		t.Fatalf("HandleLogRequest failed: %v", err)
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

	req := &agentv1.LogRequest{
		RequestId: "test-req-1",
		Follow:    true, // Keep stream open to test duplicate
		MaxBytes:  1024 * 1024,
	}
	req.Source = &agentv1.LogRequest_FilePath{FilePath: testFile}

	// Start first request
	err := handler.HandleLogRequest(context.Background(), req)
	if err != nil {
		t.Fatalf("first HandleLogRequest failed: %v", err)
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
	err = handler.HandleLogRequest(context.Background(), req)
	if err != nil {
		t.Fatalf("second HandleLogRequest failed: %v", err)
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
	err = handler.Cancel("test-req-1")
	if err != nil {
		t.Fatalf("CancelLog failed: %v", err)
	}

	// Drain all remaining messages including outcome
	// The log stream might have already sent chunks and outcome
	timeout := time.After(2 * time.Second)
	gotOutcome := false
	for !gotOutcome {
		select {
		case msg := <-sendCh:
			if msg.GetLogResult() != nil {
				gotOutcome = true
			}
			// Keep draining chunks
		case <-timeout:
			// If we timeout, the goroutine might have already completed
			// This can happen if the file watcher setup failed early
			t.Logf("Warning: did not receive outcome in cleanup (watcher may have failed)")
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

	req := &agentv1.LogRequest{
		RequestId: "test-req-1",
		Follow:    true, // Keep stream open for cancellation test
		MaxBytes:  1024 * 1024,
	}
	req.Source = &agentv1.LogRequest_FilePath{FilePath: testFile}

	// Start streaming
	err := handler.HandleLogRequest(context.Background(), req)
	if err != nil {
		t.Fatalf("HandleLogRequest failed: %v", err)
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
	err = handler.Cancel("test-req-1")
	if err != nil {
		t.Fatalf("CancelLog failed: %v", err)
	}

	// Wait for outcome - it should arrive shortly after cancellation
	var outcome *agentv1.LogResult
	timeout := time.After(3 * time.Second)
	messageCount := 0
	for outcome == nil {
		select {
		case msg, ok := <-sendCh:
			if !ok {
				t.Fatal("send channel closed before outcome received")
			}
			messageCount++
			t.Logf("Received message %d after cancel: ACK=%v, Chunk=%v, Result=%v",
				messageCount, msg.GetAck() != nil, msg.GetLogChunk() != nil, msg.GetLogResult() != nil)
			if msg.GetLogResult() != nil {
				outcome = msg.GetLogResult()
			}
			// Skip any remaining chunks
		case <-timeout:
			t.Fatalf("timeout waiting for outcome after cancellation (received %d messages)", messageCount)
		}
	}

	if !gotAck {
		t.Fatal("never received ACK")
	}

	if outcome.RequestId != "test-req-1" {
		t.Errorf("outcome has wrong request_id: expected %q, got %q", "test-req-1", outcome.RequestId)
	}

	// Should have "canceled" reason, or "error" if file watch setup failed
	if outcome.EndedReason != "canceled" && outcome.EndedReason != "error" {
		t.Errorf("expected ended_reason 'canceled' or 'error', got %q", outcome.EndedReason)
	}
	t.Logf("Test completed successfully with ended_reason=%q", outcome.EndedReason)
}

// TestLogHandler_CancelNonExistent tests cancelling non-existent stream
func TestLogHandler_CancelNonExistent(t *testing.T) {
	handler, _ := setupLogHandlerTest(t)

	err := handler.Cancel("non-existent-id")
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
			// Check if we got a outcome (end of stream)
			if msg.GetLogResult() != nil {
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

func (s *stubFileTailer) TailFile(ctx context.Context, req *agentv1.LogRequest, chunkSender func(*agentv1.LogChunk)) (*logs.LogResult, error) {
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

func findAck(t *testing.T, messages []*agentv1.LinkMsg, requestID string) *agentv1.Ack {
	for _, msg := range messages {
		if ack := msg.GetAck(); ack != nil && ack.RequestId == requestID {
			return ack
		}
	}
	t.Fatalf("ACK not found for request %s", requestID)
	return nil
}

func findLogChunks(messages []*agentv1.LinkMsg, requestID string) []*agentv1.LogChunk {
	var chunks []*agentv1.LogChunk
	for _, msg := range messages {
		if chunk := msg.GetLogChunk(); chunk != nil && chunk.RequestId == requestID {
			chunks = append(chunks, chunk)
		}
	}
	return chunks
}

func findLogResult(t *testing.T, messages []*agentv1.LinkMsg, requestID string) *agentv1.LogResult {
	for _, msg := range messages {
		if outcome := msg.GetLogResult(); outcome != nil && outcome.RequestId == requestID {
			return outcome
		}
	}
	t.Fatalf("LogResult not found for request %s", requestID)
	return nil
}

func TestFileLogBlockedSendTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "test.log")
		if err := os.WriteFile(path, []byte("data"), 0600); err != nil {
			t.Fatal(err)
		}
		h := New(make(chan *agentv1.LinkMsg), slog.Default(), nil)
		req := &agentv1.LogRequest{RequestId: "blocked", MaxDurationS: 1, Source: &agentv1.LogRequest_FilePath{FilePath: path}}
		got := h.streamLogs(t.Context(), req).GetLogResult()
		if got.EndedReason != "timeout" || got.BytesSent != 0 {
			t.Fatalf("unexpected result %v", got)
		}
	})
}

type blockedJournal struct{}

func (blockedJournal) TailJournal(ctx context.Context, req *agentv1.LogRequest, send func(*agentv1.LogChunk)) (*logs.LogResult, error) {
	send(&agentv1.LogChunk{Data: []byte("first")})
	send(&agentv1.LogChunk{Data: []byte("second")})
	return &logs.LogResult{EndedReason: "timeout", BytesSent: 11}, nil
}

func TestJournalBlockedSendTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := New(make(chan *agentv1.LinkMsg, 1), slog.Default(), nil)
		h.journalTailer = blockedJournal{}
		start := time.Now()
		req := &agentv1.LogRequest{RequestId: "blocked", MaxDurationS: 1, Source: &agentv1.LogRequest_JournalUnit{JournalUnit: "demo"}}
		got := h.streamLogs(t.Context(), req).GetLogResult()
		if got.EndedReason != "timeout" || got.BytesSent != 5 || time.Since(start) != time.Second {
			t.Fatalf("unexpected result %v", got)
		}
	})
}
