package auth

import (
	"context"
	"testing"

	apiv1 "github.com/jingxiang-z/sreplane/pkg/proto/api/v1"

	authv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestBearerTokenFromContext(t *testing.T) {
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer abc123"))
	token, err := bearerTokenFromContext(ctx)
	if err != nil {
		t.Fatalf("expected token, got err: %v", err)
	}
	if token != "abc123" {
		t.Fatalf("expected token abc123, got %s", token)
	}
}

func TestBearerTokenFromContextMissing(t *testing.T) {
	ctx := context.Background()
	if _, err := bearerTokenFromContext(ctx); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected unauthenticated error, got %v", err)
	}
}

func TestUnaryInterceptorInjectsClaims(t *testing.T) {
	authn := &fakeAuthenticator{
		claims: &Claims{Username: "alice"},
	}
	interceptor := UnaryServerInterceptor(authn)

	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer token123"))
	info := &grpc.UnaryServerInfo{FullMethod: apiv1.OperatorService_ListMachines_FullMethodName}

	handlerCalled := false
	_, err := interceptor(ctx, nil, info, func(ctx context.Context, req interface{}) (interface{}, error) {
		handlerCalled = true
		claims, ok := ClaimsFromContext(ctx)
		if !ok || claims.Username != "alice" {
			t.Fatalf("claims not injected: %+v", claims)
		}
		return "ok", nil
	})
	if err != nil {
		t.Fatalf("handler returned err: %v", err)
	}
	if !handlerCalled {
		t.Fatal("handler not called")
	}
	if authn.token != "token123" {
		t.Fatalf("expected authenticator to receive token123, got %s", authn.token)
	}
}

func TestUnaryInterceptorSkipsNonAPIService(t *testing.T) {
	authn := &fakeAuthenticator{}
	interceptor := UnaryServerInterceptor(authn)

	info := &grpc.UnaryServerInfo{FullMethod: "/agent.v1.AgentService/Stream"}
	handlerCalled := false
	_, err := interceptor(context.Background(), nil, info, func(ctx context.Context, req interface{}) (interface{}, error) {
		handlerCalled = true
		if _, ok := ClaimsFromContext(ctx); ok {
			t.Fatal("expected no claims injected")
		}
		return nil, nil
	})
	if err != nil {
		t.Fatalf("expected nil err, got %v", err)
	}
	if !handlerCalled {
		t.Fatal("handler not called")
	}
	if authn.called {
		t.Fatal("authenticator should not be invoked for agent service")
	}
}

func TestTokenReviewAuthenticator(t *testing.T) {
	client := &fakeTokenReviewClient{
		resp: &authv1.TokenReview{
			Status: authv1.TokenReviewStatus{
				Authenticated: true,
				User: authv1.UserInfo{
					Username: "alice",
					UID:      "uid-123",
					Groups:   []string{"dev"},
				},
			},
		},
	}
	authn, err := NewTokenReviewAuthenticator(TokenReviewConfig{Client: client})
	if err != nil {
		t.Fatalf("NewTokenReviewAuthenticator failed: %v", err)
	}

	claims, err := authn.Authenticate(context.Background(), "token-abc")
	if err != nil {
		t.Fatalf("Authenticate returned error: %v", err)
	}
	if claims.Username != "alice" || claims.UID != "uid-123" {
		t.Fatalf("unexpected claims: %+v", claims)
	}
	if client.last == nil || client.last.Spec.Token != "token-abc" {
		t.Fatalf("token review not invoked correctly: %+v", client.last)
	}
}

func TestTokenReviewAuthenticatorRejectsUnauthenticated(t *testing.T) {
	client := &fakeTokenReviewClient{
		resp: &authv1.TokenReview{
			Status: authv1.TokenReviewStatus{
				Authenticated: false,
			},
		},
	}
	authn, err := NewTokenReviewAuthenticator(TokenReviewConfig{Client: client})
	if err != nil {
		t.Fatalf("NewTokenReviewAuthenticator failed: %v", err)
	}
	if _, err := authn.Authenticate(context.Background(), "bad-token"); err != ErrUnauthenticated {
		t.Fatalf("expected unauthenticated, got %v", err)
	}
}

type fakeAuthenticator struct {
	token  string
	called bool
	claims *Claims
	err    error
}

func (f *fakeAuthenticator) Authenticate(ctx context.Context, token string) (*Claims, error) {
	f.token = token
	f.called = true
	if f.err != nil {
		return nil, f.err
	}
	return f.claims, nil
}

type fakeTokenReviewClient struct {
	resp *authv1.TokenReview
	err  error
	last *authv1.TokenReview
}

func (f *fakeTokenReviewClient) Create(ctx context.Context, review *authv1.TokenReview, opts metav1.CreateOptions) (*authv1.TokenReview, error) {
	f.last = review
	if f.err != nil {
		return nil, f.err
	}
	return f.resp, nil
}

func TestGRPCReviewFailureStatus(t *testing.T) {
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("authorization", "Bearer token"))
	for _, err := range []error{ErrUnauthenticated, ErrReviewUnavailable} {
		if _, got := authenticateContext(ctx, &fakeAuthenticator{err: err}); status.Code(got) != codes.Unauthenticated {
			t.Errorf("authentication error %v returned %v", err, got)
		}
	}
}
