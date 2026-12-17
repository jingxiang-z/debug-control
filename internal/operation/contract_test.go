package operation

import (
	"strings"
	"testing"
)

func TestOperationIDs(t *testing.T) {
	for _, id := range []string{"a", "run 1", strings.Repeat("x", 255)} {
		if !ValidID(id) {
			t.Errorf("rejected %q", id)
		}
	}
	for _, id := range []string{"", " ", ".", "..", "a/b", "a\\b", "a\nb", strings.Repeat("x", 256)} {
		if ValidID(id) {
			t.Errorf("accepted %q", id)
		}
	}
}

func TestLogSource(t *testing.T) {
	for _, tc := range []struct {
		file, unit string
		since      bool
		want       string
	}{
		{"app.log", "", false, "file:app.log"},
		{"", "demo", true, "journal:demo"},
		{"", "", false, ""},
		{"app.log", "demo", false, ""},
		{"app.log", "", true, ""},
	} {
		got, err := LogSource(tc.file, tc.unit, tc.since)
		if got != tc.want || (err != nil) != (tc.want == "") {
			t.Errorf("%+v: got %q, %v", tc, got, err)
		}
	}
}

func TestLimits(t *testing.T) {
	for _, tc := range []struct{ seconds, want uint32 }{
		{0, 60}, {1, 1}, {3600, 3600}, {3601, 3600},
	} {
		if got := DurationSeconds(tc.seconds); got != tc.want {
			t.Errorf("%d seconds: got %d", tc.seconds, got)
		}
	}
	for _, tc := range []struct{ bytes, want uint64 }{
		{0, 4 << 20}, {1, 1}, {5 << 20, 4 << 20},
	} {
		if got := OutputBytes(tc.bytes); got != tc.want {
			t.Errorf("%d bytes: got %d", tc.bytes, got)
		}
	}
}
