package apiserver

import (
	"context"
	"strings"

	"github.com/jingxiang-z/sreplane/internal/auth"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	authz "k8s.io/api/authorization/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type SubjectAccessReviewer interface {
	Create(context.Context, *authz.SubjectAccessReview, metav1.CreateOptions) (*authz.SubjectAccessReview, error)
}

func (s *Server) authorize(ctx context.Context, verb, resource, name string) error {
	c, ok := auth.ClaimsFromContext(ctx)
	if !ok || strings.TrimSpace(c.Username) == "" {
		return status.Error(codes.Unauthenticated, "missing authenticated username")
	}
	if s.reviewer == nil {
		return status.Error(codes.Unavailable, "authorization unavailable")
	}
	review, err := s.reviewer.Create(ctx, &authz.SubjectAccessReview{Spec: authz.SubjectAccessReviewSpec{
		User: c.Username, UID: c.UID, Groups: c.Groups,
		ResourceAttributes: &authz.ResourceAttributes{Group: "access.sreplane.io", Version: "v1", Verb: verb, Resource: resource, Name: name},
	}}, metav1.CreateOptions{})
	if err != nil || review == nil || review.Status.EvaluationError != "" {
		return status.Error(codes.Unavailable, "authorization review failed")
	}
	if review.Status.Denied || !review.Status.Allowed {
		return status.Error(codes.PermissionDenied, "access denied")
	}
	return nil
}

func (s *Server) authorizeExec(ctx context.Context) error {
	return s.authorize(ctx, "create", "exec", "")
}

func (s *Server) authorizeLogs(ctx context.Context, follow bool) error {
	verb := "get"
	if follow {
		verb = "watch"
	}
	return s.authorize(ctx, verb, "logs", "")
}
