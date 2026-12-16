// Package v1 provides the SRE Plane REST client. The server URL is an origin,
// for example https://sreplane.example.com, without an API path.
package v1

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/jingxiang-z/sreplane/internal/openapi/v1"
)

// Client wraps the generated transport. Reuse it across requests.
type Client struct {
	api *openapi.ClientWithResponses
}

type config struct {
	httpClient *http.Client
	token      func(context.Context) (string, error)
}

// Option configures a Client.
type Option func(*config)

// WithHTTPClient supplies the transport and timeout policy for the client.
func WithHTTPClient(client *http.Client) Option {
	return func(c *config) { c.httpClient = client }
}

// WithToken supplies a fixed Kubernetes bearer token.
func WithToken(token string) Option {
	return WithTokenProvider(func(context.Context) (string, error) { return token, nil })
}

// WithTokenProvider obtains a fresh bearer token before each request.
func WithTokenProvider(provider func(context.Context) (string, error)) Option {
	return func(c *config) { c.token = provider }
}

// NewClient builds a client without contacting the server.
func NewClient(origin string, options ...Option) (*Client, error) {
	u, err := url.Parse(origin)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("API URL must be an HTTP or HTTPS origin without credentials, path, query or fragment")
	}
	cfg := config{httpClient: http.DefaultClient}
	for _, option := range options {
		option(&cfg)
	}
	if cfg.httpClient == nil {
		return nil, errors.New("HTTP client is required")
	}
	if cfg.token == nil {
		return nil, errors.New("bearer token or token provider is required")
	}
	// Redirects can replay a dispatched command or start a second log stream.
	httpClient := *cfg.httpClient
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	api, err := openapi.NewClientWithResponses(origin, openapi.WithHTTPClient(&httpClient), openapi.WithRequestEditorFn(func(ctx context.Context, r *http.Request) error {
		token, err := cfg.token(ctx)
		if err != nil {
			return fmt.Errorf("resolve bearer token: %w", err)
		}
		token = strings.TrimSpace(token)
		if token == "" {
			return errors.New("bearer token is required")
		}
		r.Header.Set("Authorization", "Bearer "+token)
		return nil
	}))
	if err != nil {
		return nil, err
	}
	return &Client{api: api}, nil
}

// APIError reports an HTTP failure returned by the server.
type APIError struct {
	StatusCode int
	Code       string
	Message    string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("%s (HTTP %d): %s", e.Code, e.StatusCode, e.Message)
}

func responseError(status int, responses ...*openapi.ErrorResponse) error {
	if status == http.StatusOK {
		return errors.New("invalid API response: expected JSON")
	}
	for _, r := range responses {
		if r != nil {
			return &APIError{StatusCode: status, Code: r.Code, Message: r.Message}
		}
	}
	return &APIError{StatusCode: status, Code: "http_error", Message: http.StatusText(status)}
}

func validPathID(id string) bool {
	return strings.TrimSpace(id) != "" && !strings.ContainsAny(id, "/\\") && id != "." && id != ".."
}
