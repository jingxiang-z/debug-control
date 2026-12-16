// Package httpapi serves the operator REST API.
package httpapi

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/jingxiang-z/sreplane/internal/auth"
	"github.com/jingxiang-z/sreplane/internal/controlplane/dispatcher"
	"github.com/jingxiang-z/sreplane/internal/controlplane/k8sclient"
)

type Config struct {
	Dispatcher    *dispatcher.Dispatcher
	Authenticator auth.Authenticator
	Reviewer      auth.SubjectAccessReviewer
	MachineClient k8sclient.MachineClient
	AuditStore    AuditReader
}

type server struct{ Config }

type ErrorResponse struct {
	Code    string `json:"code" binding:"required"`
	Message string `json:"message" binding:"required"`
} // @name ErrorResponse

func fail(c *gin.Context, code int, reason, message string) {
	if code == http.StatusUnauthorized {
		c.Header("WWW-Authenticate", "Bearer")
	}
	c.AbortWithStatusJSON(code, ErrorResponse{Code: reason, Message: message})
}

// @title SRE Plane operator API
// @version v1
// @externalDocs.url https://github.com/jingxiang-z/sreplane/blob/main/README.md
// @securityDefinitions.bearerauth BearerAuth
func New(cfg Config) *gin.Engine {
	s := server{cfg}
	r := gin.New()
	r.RedirectTrailingSlash = false
	r.NoRoute(func(c *gin.Context) { fail(c, 404, "not_found", "route not found") })
	api := r.Group("/api/v1", s.authenticate)
	api.GET("/machines", s.listMachines)
	api.GET("/machines/:id", s.getMachine)
	api.GET("/audits", s.listAudits)
	api.GET("/audits/:id", s.getAudit)
	api.POST("/machines/:id/exec", s.execCommand)
	api.GET("/machines/:id/logs", s.getLogs)
	api.POST("/operations/:id/cancel", s.cancelOperation)
	return r
}

func (s server) authenticate(c *gin.Context) {
	headers := c.Request.Header.Values("Authorization")
	token, err := auth.ParseBearer(c.GetHeader("Authorization"))
	if len(headers) != 1 || err != nil {
		fail(c, 401, "unauthenticated", "expected a bearer token")
		return
	}
	if s.Authenticator == nil {
		fail(c, 503, "unavailable", "authentication unavailable")
		return
	}
	ctx := c.Request.Context()
	claims, err := s.Authenticator.Authenticate(ctx, token)
	if err != nil && err != auth.ErrUnauthenticated {
		fail(c, 503, "unavailable", "authentication unavailable")
		return
	}
	if err != nil || claims == nil {
		fail(c, 401, "unauthenticated", "invalid bearer token")
		return
	}
	c.Request = c.Request.WithContext(auth.WithClaims(ctx, claims))
}

func (s server) authorize(c *gin.Context, verb, resource, name string) bool {
	switch auth.Authorize(c.Request.Context(), s.Reviewer, verb, resource, name) {
	case nil:
		return true
	case auth.ErrUnauthenticated:
		fail(c, 401, "unauthenticated", "missing authenticated username")
	case auth.ErrDenied:
		fail(c, 403, "forbidden", "access denied")
	default:
		fail(c, 503, "unavailable", "authorization unavailable")
	}
	return false
}
