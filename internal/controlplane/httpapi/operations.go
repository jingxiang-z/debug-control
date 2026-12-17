package httpapi

import (
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jingxiang-z/sreplane/internal/auth"
	"github.com/jingxiang-z/sreplane/internal/controlplane/dispatcher"
	"k8s.io/apimachinery/pkg/util/validation"
)

type ExecBody struct {
	Command        string   `json:"command" binding:"required"`
	Args           []string `json:"args,omitempty"`
	OperationID    string   `json:"operationId,omitempty"`
	TimeoutSeconds uint32   `json:"timeoutSeconds,omitempty" minimum:"0"`
	MaxOutputBytes uint64   `json:"maxOutputBytes,omitempty" minimum:"0" format:"int64"`
} // @name ExecBody

type Cancellation struct {
	ID       string `json:"id" binding:"required"`
	Accepted bool   `json:"accepted" binding:"required"`
} // @name Cancellation

func validID(id string) bool {
	return len(id) <= 255 && strings.TrimSpace(id) != "" && id != "." && id != ".." && !strings.ContainsAny(id, "/\\") && strings.IndexFunc(id, unicode.IsControl) < 0
}

func (s server) admit(c *gin.Context, verb, resource string, op *dispatcher.Attempt) (dispatcher.DispatchMetadata, bool) {
	if op.OperationID == "" {
		op.OperationID = uuid.NewString()
	}
	op.MachineID = c.Param("id")
	claims, _ := auth.ClaimsFromContext(c.Request.Context())
	op.Actor = claims.Actor()
	meta := dispatcher.DispatchMetadata{Actor: op.Actor}
	if !s.authorize(c, verb, resource, "") {
		if c.Writer.Status() == 403 && s.Dispatcher != nil {
			s.Dispatcher.RecordDenied(*op)
		}
		return meta, false
	}
	if len(validation.IsDNS1123Subdomain(op.MachineID)) != 0 || !validID(op.OperationID) {
		fail(c, 400, "invalid_argument", "invalid machine or operation ID")
		return meta, false
	}
	if s.Dispatcher == nil {
		fail(c, 503, "unavailable", "dispatcher unavailable")
		return meta, false
	}
	return meta, true
}

// @Summary Execute a command
// @ID ExecCommand
// @Security BearerAuth
// @Description SSE started {id}, chunk {seq, stream (stdout or stderr), data (base64)}, completed {reason, exitCode, bytesStdout, bytesStderr, truncatedStdout, truncatedStderr} or error {code, message}.
// @Accept json
// @Produce text/event-stream
// @Param id path string true "Machine ID"
// @Param request body ExecBody true "Command and arguments. Limits default to and are capped at 300 seconds and 4 MiB."
// @Success 200 {string} string "Server-sent events"
// @Failure 400 {object} ErrorResponse
// @Failure 401 {object} ErrorResponse
// @Failure 403 {object} ErrorResponse
// @Failure 404 {object} ErrorResponse
// @Failure 409 {object} ErrorResponse
// @Failure 503 {object} ErrorResponse
// @Router /api/v1/machines/{id}/exec [post]
func (s server) execCommand(c *gin.Context) {
	var body ExecBody
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 1<<20)
	if c.ShouldBindJSON(&body) != nil || strings.TrimSpace(body.Command) == "" {
		fail(c, 400, "invalid_argument", "invalid command request")
		return
	}
	op := dispatcher.Attempt{OperationID: body.OperationID, Command: body.Command, Args: body.Args}
	meta, ok := s.admit(c, "create", "exec", &op)
	if !ok {
		return
	}
	h, err := s.Dispatcher.DispatchExec(c.Request.Context(), &dispatcher.ExecRequest{
		MachineID: op.MachineID, OperationID: op.OperationID, Command: body.Command, Args: body.Args,
		TimeoutSec: body.TimeoutSeconds, MaxOutputBytes: body.MaxOutputBytes,
	}, meta)
	s.stream(c, h, err)
}

// @Summary Read or follow logs
// @ID GetLogs
// @Security BearerAuth
// @Description Choose exactly one file or unit. SSE started {id}, chunk {seq, data (base64)}, completed {reason, bytesSent, truncated} or error {code, message}.
// @Produce text/event-stream
// @Param id path string true "Machine ID"
// @Param file query string false "File path"
// @Param unit query string false "Journal unit"
// @Param operationId query string false "Optional operation ID"
// @Param tail query int false "Number of lines, capped at 10000" minimum(0)
// @Param since query string false "RFC3339 start time for journal units only"
// @Param follow query bool false "Follow new entries"
// @Param maxDurationSeconds query int false "Time limit, default and maximum 300 seconds" minimum(0)
// @Param maxBytes query int false "Byte limit, default and maximum 4 MiB" minimum(0)
// @Success 200 {string} string "Server-sent events"
// @Failure 400 {object} ErrorResponse
// @Failure 401 {object} ErrorResponse
// @Failure 403 {object} ErrorResponse
// @Failure 404 {object} ErrorResponse
// @Failure 409 {object} ErrorResponse
// @Failure 503 {object} ErrorResponse
// @Router /api/v1/machines/{id}/logs [get]
func (s server) getLogs(c *gin.Context) {
	var q struct {
		File        string     `form:"file"`
		Unit        string     `form:"unit"`
		OperationID string     `form:"operationId"`
		Tail        uint32     `form:"tail"`
		Since       *time.Time `form:"since"`
		Follow      bool       `form:"follow"`
		MaxDuration uint32     `form:"maxDurationSeconds"`
		MaxBytes    uint64     `form:"maxBytes"`
	}
	if c.ShouldBindQuery(&q) != nil || (q.File == "") == (q.Unit == "") {
		fail(c, 400, "invalid_argument", "invalid log query, specify exactly one file or unit")
		return
	}
	if q.File != "" && q.Since != nil {
		fail(c, 400, "invalid_argument", "since requires a journal unit")
		return
	}
	verb := "get"
	if q.Follow {
		verb = "watch"
	}
	source := "file:" + q.File
	if q.Unit != "" {
		source = "journal:" + q.Unit
	}
	op := dispatcher.Attempt{OperationID: q.OperationID, Source: source}
	meta, ok := s.admit(c, verb, "logs", &op)
	if !ok {
		return
	}
	req := &dispatcher.LogRequest{
		MachineID: op.MachineID, OperationID: op.OperationID, FilePath: q.File, JournalUnit: q.Unit,
		TailLines: q.Tail, Follow: q.Follow, MaxDurationS: q.MaxDuration, MaxBytes: q.MaxBytes,
	}
	if q.Since != nil {
		req.SinceUnixMs = q.Since.UnixMilli()
	}
	h, err := s.Dispatcher.DispatchLogs(c.Request.Context(), req, meta)
	s.stream(c, h, err)
}

// @Summary Forward cancellation to the agent
// @ID CancelOperation
// @Security BearerAuth
// @Produce json
// @Param id path string true "Operation ID from the started event"
// @Success 202 {object} Cancellation
// @Failure 400 {object} ErrorResponse
// @Failure 401 {object} ErrorResponse
// @Failure 403 {object} ErrorResponse
// @Failure 404 {object} ErrorResponse
// @Failure 503 {object} ErrorResponse
// @Router /api/v1/operations/{id}/cancel [post]
func (s server) cancelOperation(c *gin.Context) {
	if !s.authorize(c, "create", "cancellations", "") {
		return
	}
	id := c.Param("id")
	if !validID(id) {
		fail(c, 400, "invalid_argument", "invalid operation ID")
		return
	}
	if s.Dispatcher == nil {
		fail(c, 503, "unavailable", "dispatcher unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(c.Request.Context())
	accepted, err := s.Dispatcher.Cancel(id, claims.Actor())
	if err != nil {
		fail(c, 503, "unavailable", "agent unavailable")
		return
	}
	if !accepted {
		fail(c, 404, "not_found", "operation not found")
		return
	}
	c.JSON(http.StatusAccepted, Cancellation{ID: id, Accepted: true})
}

func (s server) stream(c *gin.Context, h *dispatcher.StreamHandle, err error) {
	if err != nil {
		switch {
		case errors.Is(err, dispatcher.ErrNotConnected):
			fail(c, 404, "not_found", "agent not connected")
		case errors.Is(err, dispatcher.ErrAlreadyActive):
			fail(c, 409, "already_exists", "operation ID already active")
		case errors.Is(err, dispatcher.ErrAuditUnavailable):
			fail(c, 503, "unavailable", "audit storage unavailable")
		case errors.Is(err, dispatcher.ErrInvalidOperation):
			fail(c, 400, "invalid_argument", "invalid operation")
		default:
			fail(c, 503, "unavailable", "agent unavailable")
		}
		return
	}
	defer s.Dispatcher.Detach(h)
	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-cache")
	c.Header("X-Accel-Buffering", "no")
	writer := newEventWriter(c.Writer)
	emit := func(name string, data gin.H) bool {
		if err := writer.emit(name, data); err != nil {
			_ = c.Error(err)
			return false
		}
		return true
	}
	if !emit("started", gin.H{"id": h.RequestID}) {
		return
	}
	for {
		select {
		case <-c.Request.Context().Done():
			return
		case ev, ok := <-h.Events:
			if !ok || ev.Err != nil {
				code, message := "interrupted", "operation interrupted"
				if errors.Is(ev.Err, dispatcher.ErrRejected) {
					code, message = "rejected", "agent rejected the operation"
				}
				emit("error", gin.H{"code": code, "message": message})
				return
			}
			name, data := operationEvent(ev)
			if !emit(name, data) || name != "chunk" {
				return
			}
		}
	}
}

func operationEvent(ev dispatcher.Event) (string, gin.H) {
	if ch := ev.ExecChunk; ch != nil {
		return "chunk", gin.H{"seq": ch.Seq, "stream": ch.Stream, "data": ch.Data}
	}
	if ch := ev.LogChunk; ch != nil {
		return "chunk", gin.H{"seq": ch.Seq, "data": ch.Data}
	}
	if r := ev.ExecResult; r != nil {
		reason := r.Note
		switch reason {
		case "ok", "failed", "exited":
			if r.ExitCode < 0 {
				return "error", gin.H{"code": "exec_failed", "message": "command terminated without an exit code"}
			}
			reason = "exited"
		case "cap_hit", "killed_by_cap":
			reason = "limit_exceeded"
		case "timeout", "canceled":
		default:
			return "error", gin.H{"code": "exec_failed", "message": "command execution failed"}
		}
		data := gin.H{"reason": reason, "bytesStdout": r.BytesStdout, "bytesStderr": r.BytesStderr, "truncatedStdout": r.TruncatedStdout, "truncatedStderr": r.TruncatedStderr}
		if r.ExitCode >= 0 {
			data["exitCode"] = r.ExitCode
		}
		return "completed", data
	}
	if r := ev.LogResult; r != nil {
		reason := r.EndedReason
		switch reason {
		case "cap_hit":
			reason = "limit_exceeded"
		case "eof", "timeout", "canceled":
		default:
			return "error", gin.H{"code": "logs_failed", "message": "log collection failed"}
		}
		return "completed", gin.H{"reason": reason, "bytesSent": r.BytesSent, "truncated": r.Truncated}
	}
	return "error", gin.H{"code": "interrupted", "message": "operation interrupted"}
}
