package v1

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"

	"github.com/jingxiang-z/sreplane/internal/openapi/v1"
	"github.com/jingxiang-z/sreplane/internal/operation"
)

// Event represents the initial operation ID, an output chunk or completion.
type Event struct {
	OperationID string
	Seq         uint64
	Stream      string
	Data        []byte
	Completed   *Completion
}

// Completion reasons returned by exec and log streams.
const (
	ReasonExited        = operation.Exited
	ReasonEOF           = operation.EOF
	ReasonTimeout       = operation.Timeout
	ReasonCanceled      = operation.Canceled
	ReasonLimitExceeded = operation.LimitExceeded
)

type Completion struct {
	Reason          string `json:"reason"`
	ExitCode        *int   `json:"exitCode,omitempty"`
	BytesStdout     uint64 `json:"bytesStdout"`
	BytesStderr     uint64 `json:"bytesStderr"`
	TruncatedStdout bool   `json:"truncatedStdout"`
	TruncatedStderr bool   `json:"truncatedStderr"`
	BytesSent       uint64 `json:"bytesSent"`
	Truncated       bool   `json:"truncated"`
}

// StreamError is a terminal error after successful dispatch.
type StreamError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *StreamError) Error() string { return e.Code + ": " + e.Message }

// Stream consumes one response in order. It never reconnects.
type Stream struct {
	body                io.ReadCloser
	scanner             *bufio.Scanner
	exec, started, done bool
}

// Allow a full 4 MiB output budget encoded in base64 plus JSON framing.
const maxEventSize = 8 << 20

func newStream(resp *http.Response, exec bool) (*Stream, error) {
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		var problem openapi.ErrorResponse
		if json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&problem) == nil && problem.Code != "" {
			return nil, responseError(resp.StatusCode, &problem)
		}
		return nil, responseError(resp.StatusCode)
	}
	media, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || media != "text/event-stream" {
		resp.Body.Close()
		return nil, errors.New("expected text/event-stream response")
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(nil, maxEventSize)
	return &Stream{body: resp.Body, scanner: scanner, exec: exec}, nil
}

func (s *Stream) Close() error { return s.body.Close() }

// Recv returns one named event. Only a terminal event permits a clean EOF.
func (s *Stream) Recv() (*Event, error) {
	if s.done {
		return nil, io.EOF
	}
	event, err := s.readEvent()
	if err != nil || event.Completed != nil {
		s.done = true
		s.Close()
	}
	return event, err
}

func (s *Stream) readEvent() (*Event, error) {
	var name string
	var data strings.Builder
	for s.scanner.Scan() {
		line := s.scanner.Text()
		if line == "" {
			if data.Len() == 0 {
				name = ""
				continue
			}
			return s.decode(name, []byte(data.String()))
		}
		key, value, _ := strings.Cut(line, ":")
		value = strings.TrimPrefix(value, " ")
		switch key {
		case "event":
			name = value
		case "data":
			if data.Len()+len(value)+1 > maxEventSize {
				return nil, errors.New("event too large")
			}
			data.WriteString(value)
			data.WriteByte('\n')
		}
	}
	if err := s.scanner.Err(); err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("operation stream interrupted: %w", io.ErrUnexpectedEOF)
}

func (s *Stream) decode(name string, data []byte) (*Event, error) {
	if !s.started && name != "started" {
		return nil, errors.New("missing started event")
	}
	switch name {
	case "started":
		var start struct {
			ID string `json:"id"`
		}
		if s.started || json.Unmarshal(data, &start) != nil || !operation.ValidID(start.ID) {
			return nil, errors.New("invalid started event")
		}
		s.started = true
		return &Event{OperationID: start.ID}, nil
	case "chunk":
		var ch struct {
			Seq    *uint64
			Stream string
			Data   []byte
		}
		if json.Unmarshal(data, &ch) != nil || ch.Seq == nil || ch.Data == nil || s.exec && ch.Stream != "stdout" && ch.Stream != "stderr" {
			return nil, errors.New("invalid output chunk")
		}
		return &Event{Seq: *ch.Seq, Stream: ch.Stream, Data: ch.Data}, nil
	case "completed":
		var result Completion
		if json.Unmarshal(data, &result) != nil || !s.validCompletion(result) {
			return nil, errors.New("invalid completion event")
		}
		return &Event{Completed: &result}, nil
	case "error":
		var problem StreamError
		if json.Unmarshal(data, &problem) != nil || problem.Code == "" {
			return nil, errors.New("invalid error event")
		}
		return nil, &problem
	default:
		return nil, fmt.Errorf("unknown stream event %q", name)
	}
}

func (s *Stream) validCompletion(result Completion) bool {
	if !s.exec {
		return operation.ValidLogCompletion(result.Reason)
	}
	if result.Reason == ReasonExited {
		return result.ExitCode != nil && *result.ExitCode >= 0
	}
	return operation.ValidExecCompletion(result.Reason)
}
