package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jingxiang-z/sreplane/internal/controlplane/auditlog"
)

type AuditReader interface {
	List(context.Context, auditlog.ListParams) ([]auditlog.AuditEntry, error)
	Get(context.Context, string) (auditlog.AuditEntry, error)
}

type AuditRecord struct {
	ID                string    `json:"id" binding:"required"`
	OperationID       string    `json:"operationId" binding:"required"`
	MachineID         string    `json:"machineId" binding:"required"`
	Actor             string    `json:"actor" binding:"required"`
	Action            string    `json:"action" binding:"required"`
	Command           string    `json:"command,omitempty"`
	Args              []string  `json:"args,omitempty"`
	Source            string    `json:"source,omitempty"`
	Result            string    `json:"result" binding:"required"`
	ExitCode          *int32    `json:"exitCode,omitempty" format:"int32"`
	BytesTransferred  int64     `json:"bytesTransferred" binding:"required" format:"int64"`
	StartTime         time.Time `json:"startTime" binding:"required" format:"date-time"`
	EndTime           time.Time `json:"endTime" binding:"required" format:"date-time"`
	RecordedAt        time.Time `json:"recordedAt" binding:"required" format:"date-time"`
	CancellationActor string    `json:"cancellationActor,omitempty"`
	OriginalActor     string    `json:"originalActor,omitempty"`
	TimeToKillMs      *int32    `json:"timeToKillMs,omitempty" format:"int32"`
} // @name AuditRecord

type AuditPage struct {
	Items         []AuditRecord `json:"items" binding:"required"`
	NextPageToken string        `json:"nextPageToken" binding:"required"`
} // @name AuditPage

func auditRecord(e auditlog.AuditEntry) AuditRecord {
	return AuditRecord{
		ID: e.ID, OperationID: e.RequestID, MachineID: e.Machine, Actor: e.Actor, Action: e.Action,
		Command: e.Command, Args: e.Args, Source: e.Source, Result: e.Result, ExitCode: e.ExitCode,
		BytesTransferred: e.BytesTransferred, StartTime: e.StartTime, EndTime: e.EndTime, RecordedAt: e.RecordedAt,
		CancellationActor: e.CancellationActor, OriginalActor: e.OriginalActor, TimeToKillMs: e.TimeToKillMs,
	}
}

// @Summary List audit records, newest first
// @ID ListAudits
// @Security BearerAuth
// @Produce json
// @Param actor query string false "Exact actor username"
// @Param machineId query string false "Full machine ID"
// @Param action query string false "Action" Enums(exec,logs)
// @Param pageSize query int false "Page size, default 50 and capped at 500" minimum(0)
// @Param pageToken query string false "Continuation token from the previous page"
// @Success 200 {object} AuditPage
// @Failure 400 {object} ErrorResponse
// @Failure 401 {object} ErrorResponse
// @Failure 403 {object} ErrorResponse
// @Failure 503 {object} ErrorResponse
// @Router /api/v1/audits [get]
func (s server) listAudits(c *gin.Context) {
	if !s.authorize(c, "list", "audits", "") {
		return
	}
	var q struct {
		Actor     string `form:"actor"`
		MachineID string `form:"machineId"`
		Action    string `form:"action" binding:"omitempty,oneof=exec logs"`
		Size      uint32 `form:"pageSize"`
		Token     string `form:"pageToken"`
	}
	if err := c.ShouldBindQuery(&q); err != nil {
		fail(c, 400, "invalid_argument", "invalid page size or action")
		return
	}
	size := int(min(q.Size, 500))
	if size == 0 {
		size = 50
	}
	offset := 0
	if q.Token != "" {
		n, err := strconv.ParseUint(q.Token, 10, strconv.IntSize)
		if err != nil || n > uint64(math.MaxInt-size) {
			fail(c, 400, "invalid_argument", "invalid page token")
			return
		}
		offset = int(n)
	}
	if s.AuditStore == nil {
		fail(c, 503, "unavailable", "audit storage unavailable")
		return
	}
	entries, err := s.AuditStore.List(c.Request.Context(), auditlog.ListParams{
		Actor: q.Actor, Machine: q.MachineID, Action: q.Action, Limit: size + 1, Offset: offset,
	})
	if err != nil {
		fail(c, 503, "unavailable", "audit storage unavailable")
		return
	}
	page := AuditPage{Items: make([]AuditRecord, min(size, len(entries)))}
	for i := range page.Items {
		page.Items[i] = auditRecord(entries[i])
	}
	if len(entries) > size {
		page.NextPageToken = strconv.Itoa(offset + size)
	}
	c.JSON(http.StatusOK, page)
}

// @Summary Get an audit record
// @ID GetAudit
// @Security BearerAuth
// @Produce json
// @Param id path string true "Audit record UUID"
// @Success 200 {object} AuditRecord
// @Failure 400 {object} ErrorResponse
// @Failure 401 {object} ErrorResponse
// @Failure 403 {object} ErrorResponse
// @Failure 404 {object} ErrorResponse
// @Failure 503 {object} ErrorResponse
// @Router /api/v1/audits/{id} [get]
func (s server) getAudit(c *gin.Context) {
	id := c.Param("id")
	if !s.authorize(c, "get", "audits", id) {
		return
	}
	if len(id) != 36 || uuid.Validate(id) != nil {
		fail(c, 400, "invalid_argument", "invalid audit UUID")
		return
	}
	if s.AuditStore == nil {
		fail(c, 503, "unavailable", "audit storage unavailable")
		return
	}
	entry, err := s.AuditStore.Get(c.Request.Context(), id)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		fail(c, 404, "not_found", "audit record not found")
	case err != nil:
		fail(c, 503, "unavailable", "audit storage unavailable")
	default:
		c.JSON(http.StatusOK, auditRecord(entry))
	}
}
