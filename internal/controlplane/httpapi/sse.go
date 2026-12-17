package httpapi

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/gin-contrib/sse"
)

const eventWriteTimeout = 10 * time.Second

type eventWriter struct {
	w          http.ResponseWriter
	controller *http.ResponseController
	buf        bytes.Buffer
}

func newEventWriter(w http.ResponseWriter) *eventWriter {
	// Gin's Flush method discards errors. Flush the underlying HTTP writer
	// directly, but keep writes going through Gin for response accounting.
	transport := w
	if u, ok := w.(interface{ Unwrap() http.ResponseWriter }); ok {
		transport = u.Unwrap()
	}
	return &eventWriter{w: w, controller: http.NewResponseController(transport)}
}

func (e *eventWriter) emit(name string, data any) error {
	// The SSE encoder ignores errors on framing writes. Encode into memory
	// first so we can check the entire event in one write.
	e.buf.Reset()
	if err := sse.Encode(&e.buf, sse.Event{Event: name, Data: data}); err != nil {
		return err
	}
	err := e.controller.SetWriteDeadline(time.Now().Add(eventWriteTimeout))
	if err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	n, writeErr := e.w.Write(e.buf.Bytes())
	if writeErr != nil {
		return writeErr
	}
	if n != e.buf.Len() {
		return io.ErrShortWrite
	}
	if flushErr := e.controller.Flush(); flushErr != nil {
		return flushErr
	}
	// Quiet periods between events can last longer than the write budget.
	if err == nil {
		return e.controller.SetWriteDeadline(time.Time{})
	}
	return nil
}
