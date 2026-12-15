package apiserver

import (
	"context"

	"github.com/jingxiang-z/sreplane/internal/auth"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Server) authorize(ctx context.Context, verb, resource, name string) error {
	switch err := auth.Authorize(ctx, s.reviewer, verb, resource, name); err {
	case nil:
		return nil
	case auth.ErrUnauthenticated:
		return status.Error(codes.Unauthenticated, err.Error())
	case auth.ErrDenied:
		return status.Error(codes.PermissionDenied, err.Error())
	default:
		return status.Error(codes.Unavailable, err.Error())
	}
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
