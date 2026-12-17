package httpapi

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jingxiang-z/sreplane/internal/controlplane/dispatcher"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

// FlushError is deliberately distinct from the recorder's Flush. Calling
// Gin's Flush would hide failures from the underlying transport.
type eventRecorder struct {
	*httptest.ResponseRecorder
	deadline time.Time
	write    func([]byte) (int, error)
	flush    func() error
}

func (w *eventRecorder) SetWriteDeadline(d time.Time) error {
	w.deadline = d
	return nil
}
func (w *eventRecorder) Write(p []byte) (int, error) {
	if w.write != nil {
		return w.write(p)
	}
	return w.ResponseRecorder.Write(p)
}
func (w *eventRecorder) FlushError() error {
	if w.flush != nil {
		return w.flush()
	}
	w.Flush()
	return nil
}

func TestEventWriter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &eventRecorder{ResponseRecorder: httptest.NewRecorder()}
		c, _ := gin.CreateTestContext(w)
		writer := newEventWriter(c.Writer)
		checkDeadline := func() {
			t.Helper()
			if time.Until(w.deadline) != eventWriteTimeout {
				t.Fatalf("unexpected write deadline %v", w.deadline)
			}
		}
		w.write = func(p []byte) (int, error) { checkDeadline(); return w.ResponseRecorder.Write(p) }
		w.flush = func() error { checkDeadline(); return nil }
		for _, name := range []string{"started", "completed"} {
			if err := writer.emit(name, gin.H{"id": "test"}); err != nil {
				t.Fatal(err)
			}
			if !w.deadline.IsZero() {
				t.Fatal("deadline left active between events")
			}
			time.Sleep(2 * eventWriteTimeout)
		}
		w.write = func(p []byte) (int, error) { return len(p) - 1, nil }
		if err := writer.emit("chunk", gin.H{}); !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("short write: %v", err)
		}
	})
}

func dispatchLog(t *testing.T, a *testSession, op string) *dispatcher.StreamHandle {
	t.Helper()
	h, err := a.DispatchLogs(t.Context(), &dispatcher.LogRequest{MachineID: id, OperationID: op, FilePath: "/app.log"}, dispatcher.DispatchMetadata{})
	if err != nil {
		t.Fatal(err)
	}
	receive(t, a.sent)
	return h
}

func TestStreamWriteFailure(t *testing.T) {
	for _, failure := range []string{"write", "flush"} {
		t.Run(failure, func(t *testing.T) {
			a, _ := operations(t, "get logs")
			h := dispatchLog(t, a, "lost")
			w := &eventRecorder{ResponseRecorder: httptest.NewRecorder()}
			if failure == "write" {
				w.write = func([]byte) (int, error) { return 0, io.ErrClosedPipe }
			} else {
				w.flush = func() error { return io.ErrClosedPipe }
			}
			c, _ := gin.CreateTestContext(w)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			c.Request = httptest.NewRequestWithContext(ctx, "GET", "/", nil)
			server{Config{Dispatcher: a.Dispatcher}}.stream(c, h, nil)
			if len(c.Errors) != 1 || !errors.Is(c.Errors[0], io.ErrClosedPipe) {
				t.Fatalf("lost %s error: %v", failure, c.Errors)
			}
			if cancel := receive(t, a.sent).GetCancelRequest(); cancel.GetRequestId() != "lost" {
				t.Fatal("missing log cancellation")
			}
			a.HandleLogResult(id, &agentv1.LogResult{RequestId: "lost", EndedReason: "canceled"})
			if rec := receive(t, a.logs); rec.RequestID != "lost" {
				t.Fatal(rec)
			}
		})
	}
}

func TestStalledStreamIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := &testSession{ctx: t.Context(), sent: make(chan *agentv1.LinkMsg, 4)}
		a.Dispatcher = dispatcher.New(dispatcher.Config{AgentSender: a})
		s := server{Config{Dispatcher: a.Dispatcher}}
		slow := dispatchLog(t, a, "slow")
		writer, reader := net.Pipe()
		defer writer.Close()
		defer reader.Close()
		w := &eventRecorder{ResponseRecorder: httptest.NewRecorder()}
		w.flush = func() error {
			if w.deadline.IsZero() {
				return errors.New("missing deadline")
			}
			if err := writer.SetWriteDeadline(w.deadline); err != nil {
				return err
			}
			_, err := writer.Write(w.Body.Bytes())
			return err
		}
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequestWithContext(t.Context(), "GET", "/", nil)
		start := time.Now()
		done := make(chan struct{})
		go func() { defer close(done); s.stream(c, slow, nil) }()
		synctest.Wait()

		// Overflow one operation while the response is blocked on its first flush.
		for range cap(slow.Events) + 1 {
			a.HandleLogChunk(id, &agentv1.LogChunk{RequestId: "slow", Data: []byte("log")})
		}
		if msg := receive(t, a.sent); msg.GetCancelRequest().GetRequestId() != "slow" {
			t.Fatal(msg)
		}
		fast := dispatchLog(t, a, "fast")
		a.HandleLogResult(id, &agentv1.LogResult{RequestId: "fast", EndedReason: "eof"})
		rec := httptest.NewRecorder()
		other, _ := gin.CreateTestContext(rec)
		other.Request = httptest.NewRequestWithContext(t.Context(), "GET", "/", nil)
		s.stream(other, fast, nil)
		if !strings.Contains(rec.Body.String(), "event:completed") || time.Since(start) != 0 {
			t.Fatal("stalled reader delayed another operation")
		}
		<-done
		if time.Since(start) != eventWriteTimeout || len(c.Errors) != 1 || !errors.Is(c.Errors[0], os.ErrDeadlineExceeded) {
			t.Fatalf("unexpected stalled stream outcome after %v: %v", time.Since(start), c.Errors)
		}
		if len(a.sent) != 0 {
			t.Fatal("duplicate cancellation")
		}
		a.HandleLogResult(id, &agentv1.LogResult{RequestId: "slow", EndedReason: "canceled"})
	})
}

func TestStreamOverflowIsInterruption(t *testing.T) {
	a, _ := operations(t, "get logs")
	h := dispatchLog(t, a, "overflow")
	for range cap(h.Events) {
		a.HandleLogChunk(id, &agentv1.LogChunk{RequestId: h.RequestID, Data: []byte("data")})
	}
	// The agent finished, but the terminal event cannot fit in the full queue.
	a.HandleLogResult(id, &agentv1.LogResult{RequestId: h.RequestID, EndedReason: "eof"})
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequestWithContext(t.Context(), "GET", "/", nil)
	server{Config{Dispatcher: a.Dispatcher}}.stream(c, h, nil)
	body := w.Body.String()
	if strings.Count(body, "event:error") != 1 || !strings.Contains(body, `"code":"interrupted"`) || strings.Contains(body, "event:completed") {
		t.Fatal("expected one interrupted event and no completion")
	}
}

func TestUnknownOutcomeIsError(t *testing.T) {
	for _, ev := range []dispatcher.Event{
		{ExecResult: &dispatcher.ExecResult{}},
		{LogResult: &dispatcher.LogResult{EndedReason: "unexpected"}},
	} {
		if name, _ := operationEvent(ev); name != "error" {
			t.Errorf("unexpected %q event", name)
		}
	}
}
