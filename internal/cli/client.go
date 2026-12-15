package cli

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"

	v1 "github.com/jingxiang-z/sreplane/pkg/client/v1"
	apiv1 "github.com/jingxiang-z/sreplane/pkg/proto/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	_ "k8s.io/client-go/plugin/pkg/client/auth" // enable cloud auth providers
	"k8s.io/client-go/tools/clientcmd"
)

func (a *app) inventoryClient() (*v1.Client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{Timeout: a.DialTimeout}).DialContext
	transport.TLSHandshakeTimeout = a.DialTimeout
	// Each CLI invocation issues one inventory request.
	transport.DisableKeepAlives = true
	return v1.NewClient(a.APIURL,
		v1.WithHTTPClient(&http.Client{Transport: transport}),
		v1.WithTokenProvider(func(context.Context) (string, error) {
			token, err := a.resolveToken()
			if err == nil && token == "" {
				return "", errors.New("provide --token, SRECTL_TOKEN or a kubeconfig with a bearer token")
			}
			return token, err
		}),
	)
}

type endpointInfo struct {
	target     string
	serverName string
	plaintext  bool
	unixSocket bool
}

func (o *options) grpcClient(ctx context.Context) (apiv1.OperatorServiceClient, *grpc.ClientConn, error) {
	conn, err := o.grpcConn(ctx)
	if err != nil {
		return nil, nil, err
	}
	return apiv1.NewOperatorServiceClient(conn), conn, nil
}

func (o *options) grpcConn(ctx context.Context) (*grpc.ClientConn, error) {
	if o.OutputFormat == "yaml" {
		return nil, errors.New("YAML output is available for inventory commands only")
	}
	info, err := parseEndpoint(o.Server)
	if err != nil {
		return nil, err
	}

	var dialOpts []grpc.DialOption
	dialOpts = append(dialOpts, grpc.WithBlock())

	plaintext := info.plaintext || info.unixSocket

	if plaintext || isInsecureDefault() {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else {
		creds, err := o.tlsCredentials(info.serverName)
		if err != nil {
			return nil, err
		}
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(creds))
	}

	perRPC, err := o.perRPCCredentials(plaintext || isInsecureDefault())
	if err != nil {
		return nil, err
	}
	if perRPC != nil {
		dialOpts = append(dialOpts, grpc.WithPerRPCCredentials(perRPC))
	}

	dialCtx, cancel := o.dialCtx(ctx)
	defer cancel()

	conn, err := grpc.DialContext(dialCtx, info.target, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", info.target, err)
	}
	return conn, nil
}

func (o *options) tlsCredentials(serverName string) (credentials.TransportCredentials, error) {
	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
	}
	if serverName != "" {
		tlsCfg.ServerName = serverName
	}

	return credentials.NewTLS(tlsCfg), nil
}

func (o *options) perRPCCredentials(allowInsecure bool) (credentials.PerRPCCredentials, error) {
	token, err := o.resolveToken()
	if err != nil {
		return nil, err
	}
	if token == "" {
		return nil, nil
	}
	return &bearerCredentials{
		token:         token,
		allowInsecure: allowInsecure,
	}, nil
}

func (o *options) resolveToken() (string, error) {
	if strings.TrimSpace(o.Token) != "" {
		return strings.TrimSpace(o.Token), nil
	}

	if token := strings.TrimSpace(os.Getenv("SRECTL_TOKEN")); token != "" {
		return token, nil
	}
	o.tokenOnce.Do(func() {
		token, err := loadTokenFromKubeconfig(o.Kubeconfig)
		if err != nil {
			o.tokenErr = err
			return
		}
		o.token = token
	})

	return o.token, o.tokenErr
}

type bearerCredentials struct {
	token         string
	allowInsecure bool
}

func (b *bearerCredentials) GetRequestMetadata(ctx context.Context, _ ...string) (map[string]string, error) {
	return map[string]string{
		"authorization": fmt.Sprintf("Bearer %s", b.token),
	}, nil
}

func (b *bearerCredentials) RequireTransportSecurity() bool {
	return !b.allowInsecure
}

func parseEndpoint(raw string) (*endpointInfo, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, errors.New("server address is required")
	}

	if strings.HasPrefix(raw, "unix://") {
		return &endpointInfo{
			target:     raw,
			unixSocket: true,
			plaintext:  true,
		}, nil
	}

	var endpoint endpointInfo
	addr := strings.TrimSpace(raw)

	if strings.Contains(addr, "://") {
		u, err := url.Parse(addr)
		if err != nil {
			return nil, fmt.Errorf("invalid server %q: %w", raw, err)
		}
		switch u.Scheme {
		case "http", "grpc":
			endpoint.plaintext = true
		case "https", "grpcs":
			endpoint.plaintext = false
		default:
			return nil, fmt.Errorf("unsupported scheme %q", u.Scheme)
		}
		if u.Scheme == "unix" {
			return &endpointInfo{
				target:     raw,
				unixSocket: true,
				plaintext:  true,
			}, nil
		}
		if u.Host == "" {
			return nil, fmt.Errorf("server %q missing host", raw)
		}
		addr = u.Host
	}

	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("invalid server %q: %w", addr, err)
	}

	endpoint.target = addr
	endpoint.serverName = host
	return &endpoint, nil
}

func loadTokenFromKubeconfig(explicitPath string) (string, error) {
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	if strings.TrimSpace(explicitPath) != "" {
		loadingRules.ExplicitPath = explicitPath
	}
	cfg := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, &clientcmd.ConfigOverrides{})
	restCfg, err := cfg.ClientConfig()
	if err != nil {
		if clientcmd.IsEmptyConfig(err) {
			return "", nil
		}
		return "", fmt.Errorf("load kubeconfig: %w", err)
	}
	if strings.TrimSpace(restCfg.BearerToken) != "" {
		return strings.TrimSpace(restCfg.BearerToken), nil
	}
	if strings.TrimSpace(restCfg.BearerTokenFile) != "" {
		data, err := os.ReadFile(restCfg.BearerTokenFile)
		if err != nil {
			return "", fmt.Errorf("read bearer token file: %w", err)
		}
		return strings.TrimSpace(string(data)), nil
	}
	return "", nil
}
