package logs

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

func fileRequest(t *testing.T, content string) *agentv1.LogRequest {
	t.Helper()
	path := filepath.Join(t.TempDir(), "app.log")
	writeLog(t, path, content, os.O_TRUNC)
	return &agentv1.LogRequest{RequestId: "test", Source: &agentv1.LogRequest_FilePath{FilePath: path}}
}

func writeLog(t *testing.T, path, data string, flags int) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|flags, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(data); err != nil {
		t.Fatal(err)
	}
}

func TestFileTailerSnapshot(t *testing.T) {
	long := strings.Repeat("x", 3*logChunkSize)
	for _, tc := range []struct {
		name, data string
		lines      uint32
		limit      uint64
		want       string
		truncated  bool
	}{
		{"empty", "", 1, 0, "", false},
		{"binary", "\x00\xff\r\n\npartial", 0, 0, "\x00\xff\r\n\npartial", false},
		{"blank", "first\n\n", 1, 0, "\n", false},
		{"crlf", "skip\r\na\r\n\r\n", 2, 0, "a\r\n\r\n", false},
		{"partial", "skip\nlast", 1, 0, "last", false},
		{"all", "a\nb\n", 5, 0, "a\nb\n", false},
		{"long", "skip\n" + long, 1, 0, long, false},
		{"boundary", "skip\n" + long + "\n", 1, 0, long + "\n", false},
		{"cap", "skip\nabcde\n", 1, 3, "abc", true},
		{"exact", "abc", 0, 3, "abc", false},
		{"large capped", long, 0, logChunkSize + 1, long[:logChunkSize+1], true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := fileRequest(t, tc.data)
			req.TailLines, req.MaxBytes = tc.lines, tc.limit
			var chunks []*agentv1.LogChunk
			res, err := NewTailer(slog.Default()).Tail(t.Context(), req, collectChunks(&chunks))
			if err != nil {
				t.Fatal(err)
			}
			var got strings.Builder
			for i, c := range chunks {
				if c.RequestId != req.RequestId || c.Seq != uint64(i) || len(c.Data) == 0 || len(c.Data) > logChunkSize {
					t.Fatalf("invalid chunk %d", i)
				}
				got.Write(c.Data)
			}
			wantReason := "eof"
			if tc.limit > 0 {
				wantReason = "limit_exceeded"
			}
			if got.String() != tc.want || res.BytesSent != uint64(len(tc.want)) || res.EndedReason != wantReason || res.Truncated != tc.truncated {
				t.Fatalf("got %d bytes, want %d, result %+v", got.Len(), len(tc.want), res)
			}
		})
	}
}

func TestFileTailerFollow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		req := fileRequest(t, "skip\nfirst")
		req.TailLines, req.Follow = 1, true
		path := req.GetFilePath()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var got strings.Builder
		var result *agentv1.LogResult
		go func() {
			var err error
			result, err = NewTailer(slog.Default()).Tail(ctx, req, func(_ context.Context, c *agentv1.LogChunk) error { _, err := got.Write(c.Data); return err })
			if err != nil {
				t.Error(err)
			}
		}()
		check := func(want string) {
			t.Helper()
			time.Sleep(350 * time.Millisecond)
			synctest.Wait()
			if got.String() != want {
				t.Fatalf("got %q, want %q", got.String(), want)
			}
			got.Reset()
		}
		check("first")
		writeLog(t, path, " part", os.O_APPEND)
		check(" part")
		writeLog(t, path, "\r\n\n", os.O_APPEND)
		check("\r\n\n")
		writeLog(t, path, "x", os.O_TRUNC)
		check("x")
		writeLog(t, path, "regrown", os.O_TRUNC)
		check("regrown")
		if err := os.Rename(path, path+".1"); err != nil {
			t.Fatal(err)
		}
		writeLog(t, path+".1", " end", os.O_APPEND)
		check(" end")
		writeLog(t, path, "new\nfile\n", os.O_TRUNC)
		check("new\nfile\n")
		cancel()
		synctest.Wait()
		if result == nil || result.EndedReason != "canceled" {
			t.Fatalf("result %+v", result)
		}
	})
}

func TestFileTailerFollowFromEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		req := fileRequest(t, "old")
		req.Follow, req.MaxBytes, req.MaxDurationS = true, 4, 2
		var got strings.Builder
		var res *agentv1.LogResult
		var err error
		go func() {
			res, err = NewTailer(slog.Default()).Tail(t.Context(), req, func(_ context.Context, c *agentv1.LogChunk) error { _, err := got.Write(c.Data); return err })
		}()
		synctest.Wait()
		writeLog(t, req.GetFilePath(), "fresh", os.O_APPEND)
		time.Sleep(250 * time.Millisecond)
		synctest.Wait()
		if err != nil || res == nil || got.String() != "fres" || res.EndedReason != "limit_exceeded" || !res.Truncated {
			t.Fatalf("got %q, result %+v, err %v", got.String(), res, err)
		}
	})
}

func TestFileTailerTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		req := fileRequest(t, "abc")
		req.MaxDurationS, req.MaxRateBytesPerSec = 1, 1
		for _, follow := range []bool{true, false} {
			req.Follow = follow
			res, err := NewTailer(slog.Default()).Tail(t.Context(), req, discardChunk)
			if err != nil || res.EndedReason != "timeout" || res.BytesSent > 1 {
				t.Fatalf("result %+v, err %v", res, err)
			}
		}
	})
}

func TestFileTailerErrors(t *testing.T) {
	req := fileRequest(t, "data")
	for _, since := range []int64{1, 0} {
		req.SinceUnixMs = since
		if since == 0 {
			req.Source = &agentv1.LogRequest_FilePath{FilePath: req.GetFilePath() + ".missing"}
		}
		res, err := NewTailer(slog.Default()).Tail(t.Context(), req, func(context.Context, *agentv1.LogChunk) error { t.Error("unexpected data"); return nil })
		if err == nil || res.EndedReason != "error" {
			t.Fatalf("result %+v, err %v", res, err)
		}
	}
}
