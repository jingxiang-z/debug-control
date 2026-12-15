package auth

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	apiv1 "github.com/jingxiang-z/sreplane/pkg/proto/api/v1"

	authv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TokenReviewClient describes the subset of Kubernetes Authentication API used for TokenReviews.
type TokenReviewClient interface {
	Create(ctx context.Context, review *authv1.TokenReview, opts metav1.CreateOptions) (*authv1.TokenReview, error)
}

// Authenticator authenticates bearer tokens and returns identity claims.
type Authenticator interface {
	Authenticate(ctx context.Context, token string) (*Claims, error)
}

// TokenReviewConfig configures the TokenReviewAuthenticator.
type TokenReviewConfig struct {
	Client    TokenReviewClient
	Audiences []string
	Logger    *slog.Logger
}

// TokenReviewAuthenticator implements Authenticator via the Kubernetes TokenReview API.
type TokenReviewAuthenticator struct {
	client    TokenReviewClient
	audiences []string
	logger    *slog.Logger
}

// NewTokenReviewAuthenticator creates a TokenReviewAuthenticator.
func NewTokenReviewAuthenticator(cfg TokenReviewConfig) (*TokenReviewAuthenticator, error) {
	if cfg.Client == nil {
		return nil, fmt.Errorf("token review client is required")
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.With("component", "tokenreview-auth")
	return &TokenReviewAuthenticator{
		client:    cfg.Client,
		audiences: append([]string(nil), cfg.Audiences...),
		logger:    logger,
	}, nil
}

// Authenticate performs a TokenReview request and returns the associated claims.
func (a *TokenReviewAuthenticator) Authenticate(ctx context.Context, token string) (*Claims, error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return nil, ErrUnauthenticated
	}

	review := &authv1.TokenReview{
		Spec: authv1.TokenReviewSpec{
			Token: token,
		},
	}
	if len(a.audiences) > 0 {
		review.Spec.Audiences = append([]string(nil), a.audiences...)
	}

	resp, err := a.client.Create(ctx, review, metav1.CreateOptions{})
	if err != nil {
		a.logger.Error("token review failed", "error", err)
		return nil, ErrReviewUnavailable
	}
	if resp == nil {
		return nil, ErrReviewUnavailable
	}
	if resp.Status.Error != "" {
		a.logger.Warn("token review error", "details", resp.Status.Error)
		return nil, ErrReviewUnavailable
	}
	if !resp.Status.Authenticated {
		return nil, ErrUnauthenticated
	}

	user := resp.Status.User
	claims := &Claims{
		Subject:  firstNonEmpty(user.UID, user.Username),
		Username: user.Username,
		UID:      user.UID,
		Groups:   append([]string(nil), user.Groups...),
	}

	return claims, nil
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// UnaryServerInterceptor authenticates CLI unary RPCs.
func UnaryServerInterceptor(authenticator Authenticator) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		if authenticator == nil || !requiresAuth(info.FullMethod) {
			return handler(ctx, req)
		}

		authCtx, err := authenticateContext(ctx, authenticator)
		if err != nil {
			return nil, err
		}
		return handler(authCtx, req)
	}
}

// StreamServerInterceptor authenticates CLI streaming RPCs.
func StreamServerInterceptor(authenticator Authenticator) grpc.StreamServerInterceptor {
	return func(srv interface{}, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if authenticator == nil || !requiresAuth(info.FullMethod) {
			return handler(srv, stream)
		}

		authCtx, err := authenticateContext(stream.Context(), authenticator)
		if err != nil {
			return err
		}
		wrapped := &contextualServerStream{
			ServerStream: stream,
			ctx:          authCtx,
		}
		return handler(srv, wrapped)
	}
}

func authenticateContext(ctx context.Context, authenticator Authenticator) (context.Context, error) {
	token, err := bearerTokenFromContext(ctx)
	if err != nil {
		return nil, err
	}
	claims, err := authenticator.Authenticate(ctx, token)
	// Preserve the operator gRPC authentication status on review failures.
	if err == ErrUnauthenticated || err == ErrReviewUnavailable {
		return nil, status.Error(codes.Unauthenticated, err.Error())
	}
	if err != nil {
		return nil, err
	}
	return WithClaims(ctx, claims), nil
}

func bearerTokenFromContext(ctx context.Context) (string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nilTokenError("missing metadata")
	}
	values := md.Get("authorization")
	if len(values) == 0 {
		return nilTokenError("authorization header missing")
	}
	for _, val := range values {
		token, err := ParseBearer(val)
		if err == nil {
			return token, nil
		}
	}
	return nilTokenError("bearer token not found")
}

// ParseBearer extracts a token from a bearer authorization header.
func ParseBearer(header string) (string, error) {
	header = strings.TrimSpace(header)
	if header == "" {
		return "", fmt.Errorf("empty authorization header")
	}
	parts := strings.SplitN(header, " ", 2)
	if len(parts) != 2 {
		return "", fmt.Errorf("invalid authorization header")
	}
	if !strings.EqualFold(parts[0], "bearer") {
		return "", fmt.Errorf("authorization header is not bearer")
	}
	token := strings.TrimSpace(parts[1])
	if token == "" {
		return "", fmt.Errorf("bearer token missing")
	}
	return token, nil
}

func nilTokenError(reason string) (string, error) {
	return "", status.Errorf(codes.Unauthenticated, "invalid bearer token: %s", reason)
}

func requiresAuth(fullMethod string) bool {
	return strings.HasPrefix(fullMethod, "/"+apiv1.OperatorService_ServiceDesc.ServiceName+"/")
}

type contextualServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *contextualServerStream) Context() context.Context {
	return w.ctx
}
