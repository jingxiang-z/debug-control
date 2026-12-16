package cli

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"

	v1 "github.com/jingxiang-z/sreplane/pkg/client/v1"
	_ "k8s.io/client-go/plugin/pkg/client/auth" // enable cloud auth providers
	"k8s.io/client-go/tools/clientcmd"
)

func (a *app) restClient() (*v1.Client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{Timeout: a.DialTimeout}).DialContext
	transport.TLSHandshakeTimeout = a.DialTimeout
	transport.ResponseHeaderTimeout = a.RequestTimeout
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
