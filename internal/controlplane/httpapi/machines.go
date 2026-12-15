package httpapi

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	srev1 "github.com/jingxiang-z/sreplane/api/v1"
	"github.com/jingxiang-z/sreplane/internal/controlplane/inventory"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation"
)

type Machine struct {
	ID            string            `json:"id" binding:"required"`
	Labels        map[string]string `json:"labels" binding:"required"`
	Status        string            `json:"status" binding:"required"`
	UptimeSeconds int32             `json:"uptimeSeconds" binding:"required"`
	AgentVersion  string            `json:"agentVersion" binding:"required"`
	LastSeen      *time.Time        `json:"lastSeen,omitempty" format:"date-time"`
} // @name Machine

type MachinePage struct {
	Items         []Machine `json:"items" binding:"required"`
	NextPageToken string    `json:"nextPageToken" binding:"required"`
} // @name MachinePage

func machine(m *srev1.Machine) Machine {
	out := Machine{ID: m.Name, Labels: m.Labels, Status: m.Status.Phase, UptimeSeconds: max(0, m.Status.Uptime), AgentVersion: m.Status.AgentVersion}
	if out.Labels == nil {
		out.Labels = map[string]string{}
	}
	if !m.Status.LastHeartbeat.IsZero() {
		out.LastSeen = &m.Status.LastHeartbeat.Time
	}
	return out
}

type listQuery struct {
	Query    string `form:"q"`
	Selector string `form:"labelSelector"`
	Size     uint32 `form:"pageSize"`
	Token    string `form:"pageToken"`
}

// @Summary List machines
// @ID ListMachines
// @Security BearerAuth
// @Produce json
// @Param q query string false "Case-insensitive substring of the machine ID or label values on this page"
// @Param labelSelector query string false "Kubernetes label selector"
// @Param pageSize query int false "Page size, default 50 and capped at 1000" minimum(0)
// @Param pageToken query string false "Continuation token from the previous page"
// @Success 200 {object} MachinePage
// @Failure 400 {object} ErrorResponse
// @Failure 401 {object} ErrorResponse
// @Failure 403 {object} ErrorResponse
// @Failure 503 {object} ErrorResponse
// @Router /api/v1/machines [get]
func (s server) listMachines(c *gin.Context) {
	if !s.authorize(c, "list", "inventory", "") {
		return
	}
	var q listQuery
	if err := c.ShouldBindQuery(&q); err != nil {
		fail(c, 400, "invalid_argument", "invalid page size")
		return
	}
	if _, err := labels.Parse(q.Selector); err != nil {
		fail(c, 400, "invalid_argument", "invalid label selector")
		return
	}
	if s.MachineClient == nil {
		fail(c, 503, "unavailable", "inventory unavailable")
		return
	}
	page, err := inventory.List(c.Request.Context(), s.MachineClient, q.Selector, q.Token, q.Size, q.Query)
	if err != nil {
		inventoryError(c, err)
		return
	}
	result := MachinePage{Items: make([]Machine, len(page.Items)), NextPageToken: page.Continue}
	for i := range page.Items {
		result.Items[i] = machine(&page.Items[i])
	}
	c.JSON(http.StatusOK, result)
}

// @Summary Get a machine
// @ID GetMachine
// @Security BearerAuth
// @Produce json
// @Param id path string true "Full machine ID"
// @Success 200 {object} Machine
// @Failure 400 {object} ErrorResponse
// @Failure 401 {object} ErrorResponse
// @Failure 403 {object} ErrorResponse
// @Failure 404 {object} ErrorResponse
// @Failure 503 {object} ErrorResponse
// @Router /api/v1/machines/{id} [get]
func (s server) getMachine(c *gin.Context) {
	id := c.Param("id")
	if !s.authorize(c, "get", "inventory", id) {
		return
	}
	if len(validation.IsDNS1123Subdomain(id)) != 0 {
		fail(c, 400, "invalid_argument", "invalid machine ID")
		return
	}
	if s.MachineClient == nil {
		fail(c, 503, "unavailable", "inventory unavailable")
		return
	}
	m, err := s.MachineClient.Get(c.Request.Context(), id)
	if err != nil {
		inventoryError(c, err)
		return
	}
	c.JSON(http.StatusOK, machine(m))
}

func inventoryError(c *gin.Context, err error) {
	switch {
	case apierrors.IsNotFound(err):
		fail(c, 404, "not_found", "machine not found")
	case apierrors.IsBadRequest(err), apierrors.IsInvalid(err), apierrors.IsResourceExpired(err):
		fail(c, 400, "invalid_argument", "invalid inventory request or expired page token")
	default:
		fail(c, 503, "unavailable", "inventory unavailable")
	}
}
