package cmd

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/spf13/cobra"
)

const (
	defaultServer         = "127.0.0.1:8443"
	defaultOutputFormat   = "human"
	defaultRequestTimeout = 30 * time.Second
	defaultDialTimeout    = 10 * time.Second
)

var supportedOutputs = []string{"human", "json"}

type options struct {
	Server         string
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
		Server:         getEnv("DEBUGCTL_SERVER", defaultServer),
		RequestTimeout: parseDurationEnv("DEBUGCTL_TIMEOUT", defaultRequestTimeout),
		DialTimeout:    parseDurationEnv("DEBUGCTL_CONNECT_TIMEOUT", defaultDialTimeout),
		OutputFormat:   strings.ToLower(getEnv("DEBUGCTL_OUTPUT", defaultOutputFormat)),
		Token:          os.Getenv("DEBUGCTL_TOKEN"),
		Kubeconfig:     os.Getenv("DEBUGCTL_KUBECONFIG"),
	}
}

func (o *options) bindFlags(cmd *cobra.Command) {
	flags := cmd.PersistentFlags()
	flags.StringVar(&o.Server, "server", o.Server, "Debug Control API address (host:port or scheme://host:port)")
	flags.DurationVar(&o.RequestTimeout, "request-timeout", o.RequestTimeout, "Per-request timeout")
	flags.DurationVar(&o.DialTimeout, "connect-timeout", o.DialTimeout, "gRPC dial timeout")
	flags.StringVar(&o.OutputFormat, "output", o.OutputFormat, "Output format: human or json")
	flags.StringVar(&o.Token, "token", o.Token, "Bearer token used for authentication (overrides kubeconfig)")
	flags.StringVar(&o.Kubeconfig, "kubeconfig", o.Kubeconfig, "Path to kubeconfig for retrieving bearer token")
}

func (o *options) validate() error {
	if strings.TrimSpace(o.Server) == "" {
		return errors.New("server address is required")
	}
	validOutput := false
	for _, v := range supportedOutputs {
		if o.OutputFormat == v {
			validOutput = true
			break
		}
	}
	if !validOutput {
		return fmt.Errorf("unsupported output format %q (supported: human,json)", o.OutputFormat)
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

func parseBoolEnv(key string, fallback bool) bool {
	val := strings.TrimSpace(os.Getenv(key))
	if val == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(val)
	if err != nil {
		return fallback
	}
	return parsed
}
