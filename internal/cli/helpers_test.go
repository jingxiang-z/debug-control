package cli

import (
	"testing"
	"time"
)

func TestHumanizeUptime(t *testing.T) {
	tests := []struct {
		seconds uint64
		want    string
	}{
		{0, "-"},
		{30, "30s"},
		{65, "1m"},
		{3600, "1.0h"},
		{90000, "1d1h"},
	}
	for _, tt := range tests {
		if got := humanizeUptime(tt.seconds); got != tt.want {
			t.Fatalf("humanizeUptime(%d) = %s, want %s", tt.seconds, got, tt.want)
		}
	}
}

func TestParseSince(t *testing.T) {
	ts := time.Now().Add(-1 * time.Hour).UTC().Truncate(time.Second)
	val := ts.Format(time.RFC3339)
	got, err := parseSince(val)
	if err != nil {
		t.Fatalf("parseSince RFC3339 unexpected error: %v", err)
	}
	if got != ts.UnixMilli() {
		t.Fatalf("parseSince RFC3339 = %d, want %d", got, ts.UnixMilli())
	}

	got, err = parseSince("30s")
	if err != nil {
		t.Fatalf("parseSince duration unexpected error: %v", err)
	}
	now := time.Now().UnixMilli()
	diff := now - got
	if diff < 29000 || diff > 31000 {
		t.Fatalf("parseSince duration diff = %dms, want about 30000ms", diff)
	}

	if _, err := parseSince("bad-value"); err == nil {
		t.Fatalf("parseSince should error for invalid input")
	}
}
