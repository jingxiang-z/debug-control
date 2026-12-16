package auth

import (
	"context"
	"testing"

	authv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestParseBearer(t *testing.T) {
	for _, header := range []string{"Bearer abc123", " bearer  abc123 "} {
		if token, err := ParseBearer(header); err != nil || token != "abc123" {
			t.Errorf("%q: %q %v", header, token, err)
		}
	}
	for _, header := range []string{"", "Basic abc", "Bearer", "Bearer  "} {
		if _, err := ParseBearer(header); err == nil {
			t.Errorf("accepted %q", header)
		}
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

func TestTokenReviewUnavailable(t *testing.T) {
	for _, client := range []*fakeTokenReviewClient{
		{err: context.DeadlineExceeded}, {}, {resp: &authv1.TokenReview{Status: authv1.TokenReviewStatus{Error: "offline"}}},
	} {
		a, err := NewTokenReviewAuthenticator(TokenReviewConfig{Client: client})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Authenticate(t.Context(), "token"); err != ErrReviewUnavailable {
			t.Errorf("expected review unavailable, got %v", err)
		}
	}
}
