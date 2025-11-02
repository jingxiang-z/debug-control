package client

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jingxiang-z/debug-control/internal/agent/handlers"
	"github.com/jingxiang-z/debug-control/internal/agent/policy"
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

const (
	// sendChannelBufferSize is the buffer for outbound messages
	sendChannelBufferSize = 100

	// defaultHeartbeatInterval is how often to send status updates
	defaultHeartbeatInterval = 30 * time.Second
)

// Config holds configuration for the agent client.
type Config struct {
	ControlPlaneAddr  string
	MachineID         string
	Logger            *slog.Logger
	HeartbeatInterval time.Duration
	AgentVersion      string
}

// Client manages the agent's connection to the control plane.
type Client struct {
	config Config
	logger *slog.Logger

	// gRPC connection and stream
	conn   *grpc.ClientConn
	stream agentv1.DebugControlService_StreamClient
	client agentv1.DebugControlServiceClient

	// Communication channels
	sendCh chan *agentv1.LinkMsg

	// Policy management
	policyCache *policy.Cache

	// Handlers
	execHandler   *handlers.ExecHandler
	logHandler    *handlers.LogHandler
	cancelHandler *handlers.CancelHandler

	// State tracking
	mu         sync.RWMutex
	connected  bool
	startTime  time.Time
	lastPolicy string  // Current policy revision

	// Lifecycle
	ctx    context.Context
	cancel context.CancelFunc
}

// New creates a new agent client with the given configuration.
func New(config Config) (*Client, error) {
	if config.ControlPlaneAddr == "" {
		return nil, fmt.Errorf("control plane address is required")
	}

	if config.MachineID == "" {
		return nil, fmt.Errorf("machine ID is required")
	}

	logger := config.Logger
	if logger == nil {
		logger = slog.Default()
	}

	if config.HeartbeatInterval == 0 {
		config.HeartbeatInterval = defaultHeartbeatInterval
	}

	ctx, cancel := context.WithCancel(context.Background())

	c := &Client{
		config:      config,
		logger:      logger.With("component", "agent-client", "machine", config.MachineID),
		policyCache: policy.NewCache(),
		sendCh:      make(chan *agentv1.LinkMsg, sendChannelBufferSize),
		startTime:   time.Now(),
		ctx:         ctx,
		cancel:      cancel,
	}

	// Initialize handlers
	c.execHandler = handlers.NewExecHandler(c.sendCh, c.policyCache, logger)
	c.logHandler = handlers.NewLogHandler(c.sendCh, c.policyCache, logger)
	c.cancelHandler = handlers.NewCancelHandler(c.execHandler, c.logHandler, logger)

	return c, nil
}

// Connect establishes the gRPC connection and bidirectional stream.
func (c *Client) Connect(ctx context.Context) error {
	c.logger.Info("connecting to control plane", "addr", c.config.ControlPlaneAddr)

	// TODO: Add mTLS credentials instead of insecure
	conn, err := grpc.DialContext(ctx, c.config.ControlPlaneAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return fmt.Errorf("failed to connect: %w", err)
	}

	c.conn = conn
	c.client = agentv1.NewDebugControlServiceClient(conn)

	// Attach machine-id metadata to stream context
	md := metadata.New(map[string]string{
		"machine-id": c.config.MachineID,
	})
	streamCtx := metadata.NewOutgoingContext(c.ctx, md)

	// Establish bidirectional stream
	stream, err := c.client.Stream(streamCtx)
	if err != nil {
		c.conn.Close()
		return fmt.Errorf("failed to create stream: %w", err)
	}

	c.stream = stream
	c.mu.Lock()
	c.connected = true
	c.mu.Unlock()

	c.logger.Info("connected to control plane")
	return nil
}

// Run starts the main agent loop. This blocks until context is cancelled.
func (c *Client) Run(ctx context.Context) error {
	c.logger.Info("starting agent")

	// Connect to control plane
	if err := c.Connect(ctx); err != nil {
		return fmt.Errorf("initial connection failed: %w", err)
	}

	// Start background goroutines
	errCh := make(chan error, 3)

	go c.runSendLoop(errCh)
	go c.runReceiveLoop(errCh)
	go c.runHeartbeatLoop(errCh)

	// Wait for error or context cancellation
	select {
	case err := <-errCh:
		c.logger.Error("agent loop failed", "err", err)
		return err
	case <-ctx.Done():
		c.logger.Info("agent stopping (context cancelled)")
		return ctx.Err()
	}
}

// Close gracefully shuts down the client.
func (c *Client) Close() error {
	c.logger.Info("closing agent client")

	c.cancel()

	c.mu.Lock()
	c.connected = false
	c.mu.Unlock()

	if c.conn != nil {
		return c.conn.Close()
	}

	return nil
}

// IsConnected returns whether the client is currently connected.
func (c *Client) IsConnected() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.connected
}

// Uptime returns how long the agent has been running.
func (c *Client) Uptime() time.Duration {
	return time.Since(c.startTime)
}
