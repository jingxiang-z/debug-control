package auth

import "context"

// Claims represents identity metadata extracted from requests.
type Claims struct {
	// Subject is the opaque identity string from the authenticator.
	Subject string
	// Username is the human-readable identity (e.g. email).
	Username string
	// UID is the unique identifier returned by TokenReview.
	UID string
	// Groups lists the groups the user belongs to.
	Groups []string
}

// Actor returns the most specific identifier available for auditing.
func (c *Claims) Actor() string {
	if c == nil {
		return ""
	}
	if c.Username != "" {
		return c.Username
	}
	if c.Subject != "" {
		return c.Subject
	}
	if c.UID != "" {
		return c.UID
	}
	return ""
}

// WithClaims embeds Claims in a context for downstream retrieval.
func WithClaims(ctx context.Context, claims *Claims) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, claimsContextKey{}, claims)
}

// ClaimsFromContext extracts Claims embedded via WithClaims.
func ClaimsFromContext(ctx context.Context) (*Claims, bool) {
	if ctx == nil {
		return nil, false
	}
	claims, ok := ctx.Value(claimsContextKey{}).(*Claims)
	return claims, ok && claims != nil
}

type claimsContextKey struct{}
