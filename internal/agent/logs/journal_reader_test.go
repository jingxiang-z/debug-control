package logs

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

// Entries have timestamps 1 ms, 2 ms, ... in insertion order.
type memoryJournal struct {
	entries      []string
	pos          int
	match        string
	appendOnWait []string
}

func (r *memoryJournal) Close() error                     { return nil }
func (r *memoryJournal) AddMatch(match string) error      { r.match = match; return nil }
func (r *memoryJournal) SetDataThreshold(uint64) error    { return nil }
func (r *memoryJournal) SeekHead() error                  { r.pos = -1; return nil }
func (r *memoryJournal) SeekTail() error                  { r.pos = len(r.entries); return nil }
func (r *memoryJournal) SeekRealtimeUsec(ts uint64) error { r.pos = int(ts/1000) - 2; return nil }
func (r *memoryJournal) PreviousSkip(n uint64) (uint64, error) {
	moved := min(uint64(r.pos), n)
	r.pos -= int(moved)
	return moved, nil
}
func (r *memoryJournal) Next() (uint64, error) {
	if r.pos+1 >= len(r.entries) {
		return 0, nil
	}
	r.pos++
	return 1, nil
}
func (r *memoryJournal) Wait(d time.Duration) int {
	time.Sleep(d)
	r.entries = append(r.entries, r.appendOnWait...)
	r.appendOnWait = nil
	return 0
}
func (r *memoryJournal) GetRealtimeUsec() (uint64, error) { return uint64(r.pos+1) * 1000, nil }
func (r *memoryJournal) GetDataValueBytes(string) ([]byte, error) {
	return []byte(r.entries[r.pos]), nil
}

func readJournal(t *testing.T, r *memoryJournal, req *agentv1.LogRequest) (string, *agentv1.LogResult) {
	t.Helper()
	j := NewTailer(slog.Default())
	j.openJournal = func() (journalReader, error) { return r, nil }
	var got strings.Builder
	var seq uint64
	res, err := j.Tail(t.Context(), req, func(_ context.Context, c *agentv1.LogChunk) error {
		if c.Seq != seq || c.RequestId != req.RequestId || len(c.Data) > logChunkSize {
			t.Errorf("invalid chunk %d", seq)
		}
		seq++
		_, err := got.Write(c.Data)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.BytesSent != uint64(got.Len()) {
		t.Fatalf("sent %d, reported %d", got.Len(), res.BytesSent)
	}
	return got.String(), res
}

func TestJournalFilters(t *testing.T) {
	for _, tc := range []struct {
		name  string
		tail  uint32
		since int64
		want  string
	}{
		{"snapshot", 0, 0, "a\nb\nc\n"},
		{"last", 1, 0, "c\n"},
		{"last two", 2, 0, "b\nc\n"},
		{"exact", 3, 0, "a\nb\nc\n"},
		{"short history", 5, 0, "a\nb\nc\n"},
		{"inclusive since", 0, 2, "b\nc\n"},
		{"since narrower", 2, 3, "c\n"},
		{"tail narrower", 1, 1, "c\n"},
		{"future", 2, 4, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &memoryJournal{entries: []string{"a", "b", "c"}}
			req := &agentv1.LogRequest{RequestId: "test", Source: &agentv1.LogRequest_JournalUnit{JournalUnit: "kubelet"}, TailLines: tc.tail, SinceUnixMs: tc.since}
			got, res := readJournal(t, r, req)
			if got != tc.want || res.EndedReason != "eof" || r.match != "_SYSTEMD_UNIT=kubelet.service" {
				t.Fatalf("got %q, match %q, result %+v", got, r.match, res)
			}
		})
	}
}

func TestJournalFollow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, tc := range []struct {
			tail  uint32
			since int64
			want  string
		}{
			{0, 0, "new\n"},
			{1, 0, "last\nnew\n"},
			{0, 2, "last\nnew\n"},
			{2, 3, "new\n"},
		} {
			r := &memoryJournal{entries: []string{"old", "last"}, appendOnWait: []string{"new"}}
			req := &agentv1.LogRequest{Source: &agentv1.LogRequest_JournalUnit{JournalUnit: "demo.socket"}, TailLines: tc.tail, SinceUnixMs: tc.since, Follow: true, MaxDurationS: 1}
			got, res := readJournal(t, r, req)
			if got != tc.want || res.EndedReason != "timeout" || r.match != "_SYSTEMD_UNIT=demo.socket" {
				t.Fatalf("got %q, want %q, match %q, result %+v", got, tc.want, r.match, res)
			}
		}
	})
}

func TestJournalLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		long := strings.Repeat("x", 3*logChunkSize)
		r := &memoryJournal{entries: []string{long}}
		req := &agentv1.LogRequest{Source: &agentv1.LogRequest_JournalUnit{JournalUnit: "demo.service"}, MaxBytes: logChunkSize + 1}
		got, res := readJournal(t, r, req)
		if got != long[:req.MaxBytes] || res.EndedReason != "limit_exceeded" || !res.Truncated {
			t.Fatalf("result %+v", res)
		}
		req.MaxDurationS, req.MaxRateBytesPerSec = 1, 2
		got, res = readJournal(t, r, req)
		if got != "xx" || res.EndedReason != "timeout" {
			t.Fatalf("result %+v", res)
		}
	})
}
