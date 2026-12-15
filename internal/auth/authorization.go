package auth

import (
	"context"
	"errors"
	"strings"

	authz "k8s.io/api/authorization/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type SubjectAccessReviewer interface {
	Create(context.Context, *authz.SubjectAccessReview, metav1.CreateOptions) (*authz.SubjectAccessReview, error)
}

var (
	ErrUnauthenticated   = errors.New("authentication required")
	ErrReviewUnavailable = errors.New("Kubernetes review unavailable")
	ErrDenied            = errors.New("access denied")
)

// Authorize checks one cluster-scoped operation against the caller's current grants.
func Authorize(ctx context.Context, reviewer SubjectAccessReviewer, verb, resource, name string) error {
	c, ok := ClaimsFromContext(ctx)
	if !ok || strings.TrimSpace(c.Username) == "" {
		return ErrUnauthenticated
	}
	if reviewer == nil {
		return ErrReviewUnavailable
	}
	review, err := reviewer.Create(ctx, &authz.SubjectAccessReview{Spec: authz.SubjectAccessReviewSpec{
		User: c.Username, UID: c.UID, Groups: c.Groups,
		ResourceAttributes: &authz.ResourceAttributes{Group: "access.sreplane.io", Version: "v1", Verb: verb, Resource: resource, Name: name},
	}}, metav1.CreateOptions{})
	if err != nil || review == nil || review.Status.EvaluationError != "" {
		return ErrReviewUnavailable
	}
	if review.Status.Denied || !review.Status.Allowed {
		return ErrDenied
	}
	return nil
}
