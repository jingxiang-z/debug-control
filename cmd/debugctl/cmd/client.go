package cmd

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"

	apiv1 "github.com/jingxiang-z/debug-control/pkg/proto/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	_ "k8s.io/client-go/plugin/pkg/client/auth" // enable cloud auth providers
	"k8s.io/client-go/tools/clientcmd"
)

type endpointInfo struct {
	target     string
	serverName string
	plaintext  bool
	unixSocket bool
}

func (o *options) apiClient(ctx context.Context) (apiv1.DebugAPIServiceClient, *grpc.ClientConn, error) {
	conn, err := o.grpcConn(ctx)
	if err != nil {
		return nil, nil, err
	}
	return apiv1.NewDebugAPIServiceClient(conn), conn, nil
}

func (o *options) grpcConn(ctx context.Context) (*grpc.ClientConn, error) {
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
