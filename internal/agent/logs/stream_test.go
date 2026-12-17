package logs

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

func discardChunk(context.Context, *agentv1.LogChunk) error { return nil }

func collectChunks(chunks *[]*agentv1.LogChunk) ChunkSender {
	return func(_ context.Context, c *agentv1.LogChunk) error {
		*chunks = append(*chunks, c)
		return nil
	}
}

func TestStreamDelivery(t *testing.T) {
	for _, source := range []string{"file", "journal"} {
		t.Run(source, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				message := strings.Repeat("x", logChunkSize+10)
				req := fileRequest(t, message+"\n")
				tailer := NewTailer(slog.Default())
				if source == "journal" {
					req.Source = &agentv1.LogRequest_JournalUnit{JournalUnit: "demo"}
					tailer.openJournal = func() (journalReader, error) { return &memoryJournal{entries: []string{message}}, nil }
				}

				req.AuditId = "audit"
				req.MaxDurationS = 1
				for _, tc := range []struct {
					name, reason string
					failure      error
				}{
					{"deadline", "timeout", nil},
					{"cancellation", "canceled", context.Canceled},
					{"transport", "error", errors.New("send failed")},
				} {
					var calls uint64
					res, err := tailer.Tail(t.Context(), req, func(ctx context.Context, c *agentv1.LogChunk) error {
						if c.Seq != calls || c.RequestId != req.RequestId {
							t.Fatal("incorrect chunk identity")
						}
						calls++
						if calls == 1 {
							return nil
						}
						if tc.failure != nil {
							return tc.failure
						}
						select {
						case <-ctx.Done():
							return ctx.Err()
						case <-time.After(2 * time.Second):
							t.Fatal("sender did not receive stream deadline")
							return nil
						}
					})
					if tc.reason == "error" && !errors.Is(err, tc.failure) || tc.reason != "error" && err != nil {
						t.Fatalf("%s: unexpected error %v", tc.name, err)
					}
					if res.RequestId != req.RequestId || res.AuditId != req.AuditId {
						t.Fatal("incorrect result identity")
					}
					if calls != 2 || res.BytesSent != logChunkSize || res.EndedReason != tc.reason || res.Truncated {
						t.Fatalf("%s: calls %d, result %+v, err %v", tc.name, calls, res, err)
					}
				}
			})
		})
	}
}

func TestCancellationAfterAcceptedChunk(t *testing.T) {
	req := fileRequest(t, strings.Repeat("x", logChunkSize+1))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result, err := NewTailer(slog.Default()).Tail(ctx, req, func(context.Context, *agentv1.LogChunk) error {
		cancel()
		return nil
	})
	if err != nil || result.EndedReason != "canceled" || result.BytesSent != logChunkSize {
		t.Fatalf("lost accepted chunk on cancellation: %v, %v", result, err)
	}
}
