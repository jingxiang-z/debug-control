package k8sclient

import (
	"log/slog"
	"os"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// Client provides access to Kubernetes API operations for Debug Control.
type Client struct {
	config        *rest.Config
	dynamicClient dynamic.Interface
	kubeClient    kubernetes.Interface
	logger        *slog.Logger
}

// Config configures the Kubernetes client.
type Config struct {
	// Kubeconfig is the path to the kubeconfig file.
	// If empty, uses in-cluster config.
	Kubeconfig string

	// Logger for client operations.
	Logger *slog.Logger
}

// New creates a new Kubernetes client.
// It tries in-cluster config first, then falls back to kubeconfig if provided.
func New(cfg Config) (*Client, error) {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.With("component", "k8sclient")

	// Build rest config
	config, err := buildConfig(cfg.Kubeconfig, logger)
	if err != nil {
		return nil, err
	}

	// Create dynamic client for CRD access
	dynamicClient, err := dynamic.NewForConfig(config)
	if err != nil {
		return nil, err
	}

	// Create typed clientset for core/typed APIs.
	kubeClient, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, err
	}

	logger.Info("kubernetes client initialized successfully")

	return &Client{
		config:        config,
		dynamicClient: dynamicClient,
		kubeClient:    kubeClient,
		logger:        logger,
	}, nil
}

// buildConfig creates a Kubernetes rest.Config.
// It tries in-cluster config first, then kubeconfig from the provided path or default location.
func buildConfig(kubeconfig string, logger *slog.Logger) (*rest.Config, error) {
	// Try in-cluster config first
	config, err := rest.InClusterConfig()
	if err == nil {
		logger.Info("using in-cluster kubernetes config")
		return config, nil
	}

	logger.Debug("in-cluster config not available, trying kubeconfig", "error", err)

	// Fall back to kubeconfig
	if kubeconfig == "" {
		// Try default kubeconfig location
		if home := os.Getenv("HOME"); home != "" {
			kubeconfig = home + "/.kube/config"
		}
	}

	if kubeconfig == "" {
		return nil, err // return original in-cluster error
	}

	config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return nil, err
	}

	logger.Info("using kubeconfig", "path", kubeconfig)
	return config, nil
}

// Machines returns a client for Machine CRD operations.
func (c *Client) Machines() MachineClient {
	return &machineClient{
		dynamicClient: c.dynamicClient,
		logger:        c.logger.With("resource", "machines"),
	}
}

// Policies returns a client for Policy CRD operations.
func (c *Client) Policies() PolicyClient {
	return &policyClient{
		dynamicClient: c.dynamicClient,
		logger:        c.logger.With("resource", "policies"),
	}
}

// Kubernetes returns the typed clientset for Kubernetes core/typed APIs.
func (c *Client) Kubernetes() kubernetes.Interface {
	return c.kubeClient
}
