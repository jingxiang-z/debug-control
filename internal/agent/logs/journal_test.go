package logs

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/coreos/go-systemd/v22/sdjournal"
	"github.com/jingxiang-z/debug-control/internal/agent/policy"
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
)

// checkJournaldAvailable checks if journald is available for testing
func checkJournaldAvailable(t *testing.T) {
	t.Helper()

	// Try to open journal
	j, err := sdjournal.NewJournal()
	if err != nil {
		t.Skipf("journald not available: %v", err)
	}
	j.Close()
}

// setupJournalTailerTest creates a JournalTailer with test policy
func setupJournalTailerTest(t *testing.T, allowedUnits []string) (*JournalTailer, *policy.Cache) {
	t.Helper()

	cache := policy.NewCache()

	// Set test policy
	testPolicy := &agentv1.PolicyUpdate{
		Revision:          "test-rev-1",
		AllowLogGlobs:     []string{}, // Not used for journal
		AllowJournalUnits: allowedUnits,
	}
	cache.Update(testPolicy)

	return NewJournalTailer(cache, slog.Default()), cache
}

// TestJournalTailer_PolicyDenied tests that requests are denied when unit doesn't match policy
func TestJournalTailer_PolicyDenied(t *testing.T) {
	checkJournaldAvailable(t)

	tailer, _ := setupJournalTailerTest(t, []string{"sshd.service"})

	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		Source:    &agentv1.LogReq_JournalUnit{JournalUnit: "nginx.service"}, // Not allowed
	}

	chunkSender := func(chunk *commonv1.LogChunk) {
		t.Error("chunkSender should not be called for denied request")
	}

	result, err := tailer.TailJournal(context.Background(), req, chunkSender)

	if err == nil {
		t.Fatal("expected error for policy denied")
	}

	if !strings.Contains(err.Error(), "policy denied") {
		t.Errorf("expected policy denied error, got: %v", err)
	}

	if result.EndedReason != "denied" {
		t.Errorf("expected ended_reason=denied, got %s", result.EndedReason)
	}
}

// TestJournalTailer_BasicRead tests basic journal reading
func TestJournalTailer_BasicRead(t *testing.T) {
	checkJournaldAvailable(t)

	if testing.Short() {
		t.Skip("skipping journal integration test in short mode")
	}

	// Use a common system unit that should have entries
	tailer, _ := setupJournalTailerTest(t, []string{"systemd-journald.service"})

	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		Source:    &agentv1.LogReq_JournalUnit{JournalUnit: "systemd-journald.service"},
		TailLines: 5, // Only read last 5 entries
	}

	var chunks []*commonv1.LogChunk
	chunkSender := func(chunk *commonv1.LogChunk) {
		chunks = append(chunks, chunk)
	}

	result, err := tailer.TailJournal(context.Background(), req, chunkSender)

	if err != nil {
		t.Fatalf("TailJournal failed: %v", err)
	}

	if result.EndedReason != "eof" {
		t.Errorf("expected ended_reason=eof, got %s", result.EndedReason)
	}

	if len(chunks) == 0 {
		t.Log("Warning: no journal entries found (this might be expected in some environments)")
	} else {
		t.Logf("Read %d journal entries, %d bytes total", len(chunks), result.BytesSent)

		// Verify sequence numbers are sequential
		for i, chunk := range chunks {
			if chunk.Seq != uint64(i) {
				t.Errorf("chunk %d has wrong sequence: expected %d, got %d", i, i, chunk.Seq)
			}

			if chunk.RequestId != "test-req-1" {
				t.Errorf("chunk %d has wrong request_id: expected %q, got %q", i, "test-req-1", chunk.RequestId)
			}
		}
	}
}

// TestJournalTailer_SizeLimit tests that size limit is enforced
func TestJournalTailer_SizeLimit(t *testing.T) {
	checkJournaldAvailable(t)

	if testing.Short() {
		t.Skip("skipping journal integration test in short mode")
	}

	tailer, _ := setupJournalTailerTest(t, []string{"systemd-journald.service"})

	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		Source:    &agentv1.LogReq_JournalUnit{JournalUnit: "systemd-journald.service"},
		MaxBytes:  100, // Very small limit
	}

	var chunks []*commonv1.LogChunk
	chunkSender := func(chunk *commonv1.LogChunk) {
		chunks = append(chunks, chunk)
	}

	result, err := tailer.TailJournal(context.Background(), req, chunkSender)

	if err != nil {
		t.Fatalf("TailJournal failed: %v", err)
	}

	if result.BytesSent > 100 {
		t.Errorf("exceeded max_bytes: sent %d, limit 100", result.BytesSent)
	}

	if result.EndedReason != "cap_hit" {
		t.Errorf("expected ended_reason=cap_hit, got %s", result.EndedReason)
	}

	if !result.Truncated {
		t.Error("expected truncated flag to be set")
	}
}

// TestJournalTailer_ContextCancellation tests that context cancellation stops streaming
func TestJournalTailer_ContextCancellation(t *testing.T) {
	checkJournaldAvailable(t)

	if testing.Short() {
		t.Skip("skipping journal integration test in short mode")
	}

	tailer, _ := setupJournalTailerTest(t, []string{"systemd-journald.service"})

	// Create context that's already cancelled
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		Source:    &agentv1.LogReq_JournalUnit{JournalUnit: "systemd-journald.service"},
		Follow:    true, // Follow mode to test cancellation
	}

	chunkSender := func(chunk *commonv1.LogChunk) {}

	result, err := tailer.TailJournal(ctx, req, chunkSender)

	if err != nil {
		t.Fatalf("TailJournal failed: %v", err)
	}

	if result.EndedReason != "canceled" {
		t.Errorf("expected ended_reason=canceled, got %s", result.EndedReason)
	}
}

// TestJournalTailer_Timeout tests that timeout is enforced
func TestJournalTailer_Timeout(t *testing.T) {
	checkJournaldAvailable(t)

	if testing.Short() {
		t.Skip("skipping journal integration test in short mode")
	}

	tailer, _ := setupJournalTailerTest(t, []string{"systemd-journald.service"})

	req := &agentv1.LogReq{
		RequestId:    "test-req-1",
		Source:       &agentv1.LogReq_JournalUnit{JournalUnit: "systemd-journald.service"},
		Follow:       true, // Follow mode so we don't hit EOF
		MaxDurationS: 1,    // 1 second timeout
	}

	chunkSender := func(chunk *commonv1.LogChunk) {}

	start := time.Now()
	result, err := tailer.TailJournal(context.Background(), req, chunkSender)
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("TailJournal failed: %v", err)
	}

	if result.EndedReason != "timeout" {
		t.Errorf("expected ended_reason=timeout, got %s", result.EndedReason)
	}

	// Should take approximately 1 second (allow some tolerance)
	if elapsed < 900*time.Millisecond || elapsed > 1500*time.Millisecond {
		t.Errorf("timeout timing off: took %v, expected ~1s", elapsed)
	}
}

// TestJournalTailer_TailLines tests reading last N lines
func TestJournalTailer_TailLines(t *testing.T) {
	checkJournaldAvailable(t)

	if testing.Short() {
		t.Skip("skipping journal integration test in short mode")
	}

	tailer, _ := setupJournalTailerTest(t, []string{"systemd-journald.service"})

	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		Source:    &agentv1.LogReq_JournalUnit{JournalUnit: "systemd-journald.service"},
		TailLines: 10,
	}

	var chunks []*commonv1.LogChunk
	chunkSender := func(chunk *commonv1.LogChunk) {
		chunks = append(chunks, chunk)
	}

	result, err := tailer.TailJournal(context.Background(), req, chunkSender)

	if err != nil {
		t.Fatalf("TailJournal failed: %v", err)
	}

	if result.EndedReason != "eof" {
		t.Errorf("expected ended_reason=eof, got %s", result.EndedReason)
	}

	// Should get at most 10 entries (might be less if journal has fewer entries)
	if len(chunks) > 10 {
		t.Errorf("expected at most 10 chunks, got %d", len(chunks))
	}

	t.Logf("Read %d entries with tail_lines=10", len(chunks))
}

// TestJournalTailer_SinceTimestamp tests reading logs since a timestamp
func TestJournalTailer_SinceTimestamp(t *testing.T) {
	checkJournaldAvailable(t)

	if testing.Short() {
		t.Skip("skipping journal integration test in short mode")
	}

	tailer, _ := setupJournalTailerTest(t, []string{"systemd-journald.service"})

	// Get timestamp from 1 minute ago
	since := time.Now().Add(-1 * time.Minute).UnixMilli()

	req := &agentv1.LogReq{
		RequestId:   "test-req-1",
		Source:      &agentv1.LogReq_JournalUnit{JournalUnit: "systemd-journald.service"},
		SinceUnixMs: since,
	}

	var chunks []*commonv1.LogChunk
	chunkSender := func(chunk *commonv1.LogChunk) {
		chunks = append(chunks, chunk)
	}

	result, err := tailer.TailJournal(context.Background(), req, chunkSender)

	if err != nil {
		t.Fatalf("TailJournal failed: %v", err)
	}

	if result.EndedReason != "eof" {
		t.Errorf("expected ended_reason=eof, got %s", result.EndedReason)
	}

	t.Logf("Read %d entries since timestamp %d", len(chunks), since)
}

// TestJournalTailer_EmptyUnit tests handling of unit with no entries
func TestJournalTailer_EmptyUnit(t *testing.T) {
	checkJournaldAvailable(t)

	if testing.Short() {
		t.Skip("skipping journal integration test in short mode")
	}

	// Allow the nonexistent unit
	tailer, _ := setupJournalTailerTest(t, []string{"nonexistent-test-unit-12345.service"})

	// Use a unit name that's unlikely to exist
	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		Source:    &agentv1.LogReq_JournalUnit{JournalUnit: "nonexistent-test-unit-12345.service"},
	}

	var chunks []*commonv1.LogChunk
	chunkSender := func(chunk *commonv1.LogChunk) {
		chunks = append(chunks, chunk)
	}

	result, err := tailer.TailJournal(context.Background(), req, chunkSender)

	if err != nil {
		t.Fatalf("TailJournal failed: %v", err)
	}

	if result.EndedReason != "eof" {
		t.Errorf("expected ended_reason=eof, got %s", result.EndedReason)
	}

	if len(chunks) != 0 {
		t.Errorf("expected 0 chunks for nonexistent unit, got %d", len(chunks))
	}

	if result.BytesSent != 0 {
		t.Errorf("expected 0 bytes sent, got %d", result.BytesSent)
	}
}

// TestJournalTailer_SequenceNumbers tests that sequence numbers are correct
func TestJournalTailer_SequenceNumbers(t *testing.T) {
	checkJournaldAvailable(t)

	if testing.Short() {
		t.Skip("skipping journal integration test in short mode")
	}

	tailer, _ := setupJournalTailerTest(t, []string{"systemd-journald.service"})

	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		Source:    &agentv1.LogReq_JournalUnit{JournalUnit: "systemd-journald.service"},
		TailLines: 5,
	}

	var chunks []*commonv1.LogChunk
	chunkSender := func(chunk *commonv1.LogChunk) {
		chunks = append(chunks, chunk)
	}

	result, err := tailer.TailJournal(context.Background(), req, chunkSender)

	if err != nil {
		t.Fatalf("TailJournal failed: %v", err)
	}

	// Verify sequence numbers start at 0 and increment by 1
	for i, chunk := range chunks {
		expectedSeq := uint64(i)
		if chunk.Seq != expectedSeq {
			t.Errorf("chunk %d: expected seq=%d, got seq=%d", i, expectedSeq, chunk.Seq)
		}

		if chunk.RequestId != "test-req-1" {
			t.Errorf("chunk %d has wrong request_id: expected %q, got %q", i, "test-req-1", chunk.RequestId)
		}

		if len(chunk.Data) == 0 {
			t.Errorf("chunk %d has empty data", i)
		}
	}

	t.Logf("Verified %d chunks with correct sequence numbers, %d bytes total",
		len(chunks), result.BytesSent)
}

// TestJournalTailer_PolicyCacheUnavailable tests handling when policy cache fails
func TestJournalTailer_PolicyCacheUnavailable(t *testing.T) {
	checkJournaldAvailable(t)

	// Create cache with no policy
	cache := policy.NewCache()
	tailer := NewJournalTailer(cache, slog.Default())

	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		Source:    &agentv1.LogReq_JournalUnit{JournalUnit: "systemd-journald.service"},
	}

	chunkSender := func(chunk *commonv1.LogChunk) {
		t.Error("chunkSender should not be called when policy unavailable")
	}

	result, err := tailer.TailJournal(context.Background(), req, chunkSender)

	if err == nil {
		t.Fatal("expected error when policy unavailable")
	}

	if result.EndedReason != "error" {
		t.Errorf("expected ended_reason=error, got %s", result.EndedReason)
	}
}

// TestJournalTailer_FollowMode tests that follow mode works (briefly)
func TestJournalTailer_FollowMode(t *testing.T) {
	checkJournaldAvailable(t)

	if testing.Short() {
		t.Skip("skipping journal integration test in short mode")
	}

	tailer, _ := setupJournalTailerTest(t, []string{"systemd-journald.service"})

	// Use a short timeout to test follow mode without hanging
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	req := &agentv1.LogReq{
		RequestId: "test-req-1",
		Source:    &agentv1.LogReq_JournalUnit{JournalUnit: "systemd-journald.service"},
		Follow:    true,
		TailLines: 5, // Start with last 5 entries
	}

	var chunks []*commonv1.LogChunk
	chunkSender := func(chunk *commonv1.LogChunk) {
		chunks = append(chunks, chunk)
	}

	result, err := tailer.TailJournal(ctx, req, chunkSender)

	if err != nil {
		t.Fatalf("TailJournal failed: %v", err)
	}

	// Should be canceled by context timeout
	if result.EndedReason != "canceled" {
		t.Errorf("expected ended_reason=canceled, got %s", result.EndedReason)
	}

	t.Logf("Follow mode read %d entries before cancellation", len(chunks))
}
