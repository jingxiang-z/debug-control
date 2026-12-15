package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/spf13/cobra"
)

const (
	defaultServer         = "127.0.0.1:8443"
	defaultOutputFormat   = "table"
	defaultRequestTimeout = 30 * time.Second
	defaultDialTimeout    = 10 * time.Second
)

type options struct {
	Server         string
	APIURL         string
	RequestTimeout time.Duration
	DialTimeout    time.Duration
	OutputFormat   string
	Token          string
	Kubeconfig     string

	tokenOnce sync.Once
	token     string
	tokenErr  error
}

func newOptions() *options {
	return &options{
		APIURL:         getEnv("SRECTL_API_URL", "http://127.0.0.1:8080"),
		Server:         getEnv("SRECTL_SERVER", defaultServer),
		RequestTimeout: parseDurationEnv("SRECTL_TIMEOUT", defaultRequestTimeout),
		DialTimeout:    parseDurationEnv("SRECTL_CONNECT_TIMEOUT", defaultDialTimeout),
		OutputFormat:   strings.ToLower(getEnv("SRECTL_OUTPUT", defaultOutputFormat)),
		Kubeconfig:     os.Getenv("SRECTL_KUBECONFIG"),
	}
}

func (o *options) bindFlags(cmd *cobra.Command) {
	flags := cmd.PersistentFlags()
	flags.StringVar(&o.Server, "server", o.Server, "gRPC address for exec, logs and cancel")
	flags.StringVar(&o.APIURL, "api-url", o.APIURL, "REST API origin for machines and audits")
	flags.DurationVar(&o.RequestTimeout, "request-timeout", o.RequestTimeout, "Per-request timeout")
	flags.DurationVar(&o.DialTimeout, "connect-timeout", o.DialTimeout, "Connection timeout")
	flags.StringVarP(&o.OutputFormat, "output", "o", o.OutputFormat, "Output format: table, json or yaml (get and describe only)")
	flags.StringVar(&o.Token, "token", o.Token, "Bearer token used for authentication (overrides kubeconfig)")
	flags.StringVar(&o.Kubeconfig, "kubeconfig", o.Kubeconfig, "Path to kubeconfig for retrieving bearer token")
}

func (o *options) validate() error {
	supportedOutputs := []string{"table", "human", "json", "yaml"}
	if !slices.Contains(supportedOutputs, o.OutputFormat) {
		return fmt.Errorf("unsupported output format %q (supported: %s)", o.OutputFormat, strings.Join(supportedOutputs, ", "))
	}
	if o.RequestTimeout <= 0 {
		return errors.New("request-timeout must be positive")
	}
	if o.DialTimeout <= 0 {
		return errors.New("connect-timeout must be positive")
	}
	return nil
}

func (o *options) useJSON() bool {
	return o.OutputFormat == "json"
}

func (o *options) requestCtx(parent context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	return context.WithTimeout(parent, o.RequestTimeout)
}

func (o *options) dialCtx(parent context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	return context.WithTimeout(parent, o.DialTimeout)
}

func getEnv(key, fallback string) string {
	if val := strings.TrimSpace(os.Getenv(key)); val != "" {
		return val
	}
	return fallback
}

func parseDurationEnv(key string, fallback time.Duration) time.Duration {
	val := strings.TrimSpace(os.Getenv(key))
	if val == "" {
		return fallback
	}
	d, err := time.ParseDuration(val)
	if err != nil {
		return fallback
	}
	return d
}
