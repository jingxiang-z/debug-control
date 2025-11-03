package client

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jingxiang-z/debug-control/internal/agent/audit"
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

	// defaultAuditQueueSize is the maximum number of audit records to buffer
	defaultAuditQueueSize = 1000

	// defaultAuditQueuePath is the default path for the audit queue file
	defaultAuditQueuePath = "/var/lib/debugd/audit.queue"

	// defaultReconnectBaseDelay is the initial delay before reconnection attempts
	defaultReconnectBaseDelay = 1 * time.Second

	// defaultReconnectMaxDelay is the maximum delay between reconnection attempts
	defaultReconnectMaxDelay = 60 * time.Second

	// defaultReconnectMaxRetries is the maximum number of consecutive reconnection failures before giving up (0 = infinite)
	defaultReconnectMaxRetries = 0

	// connectionTimeout is the timeout for each individual connection attempt
	connectionTimeout = 5 * time.Second
)

// Config holds configuration for the agent client.
type Config struct {
	ControlPlaneAddr    string
	MachineID           string
	Logger              *slog.Logger
	HeartbeatInterval   time.Duration
	AgentVersion        string
	AuditQueuePath      string        // Path to audit queue file
	AuditQueueSize      int           // Max number of audit records to buffer
	ReconnectBaseDelay  time.Duration // Initial delay before reconnection attempts
	ReconnectMaxDelay   time.Duration // Maximum delay between reconnection attempts
	ReconnectMaxRetries int           // Max consecutive failures before giving up (0 = infinite)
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

	// Audit log management
	auditQueue    *audit.Queue
	auditUploader *audit.Uploader

	// Handlers
	execHandler   *handlers.ExecHandler
	logHandler    *handlers.LogHandler
	cancelHandler *handlers.CancelHandler

	// State tracking
	mu                sync.RWMutex
	connected         bool
	connectionState   string // CONNECTED, DISCONNECTED, RECONNECTING
	startTime         time.Time
	lastPolicy        string // Current policy revision
	reconnectAttempts int    // Current consecutive reconnect attempts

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

	if config.AuditQueuePath == "" {
		config.AuditQueuePath = defaultAuditQueuePath
	}

	if config.AuditQueueSize <= 0 {
		config.AuditQueueSize = defaultAuditQueueSize
	}

	if config.ReconnectBaseDelay == 0 {
		config.ReconnectBaseDelay = defaultReconnectBaseDelay
	}

	if config.ReconnectMaxDelay == 0 {
		config.ReconnectMaxDelay = defaultReconnectMaxDelay
	}

	// ReconnectMaxRetries can be 0 (infinite), so don't set a default if not specified

	ctx, cancel := context.WithCancel(context.Background())

	c := &Client{
		config:          config,
		logger:          logger.With("component", "agent-client", "machine", config.MachineID),
		policyCache:     policy.NewCache(),
		sendCh:          make(chan *agentv1.LinkMsg, sendChannelBufferSize),
		startTime:       time.Now(),
		connectionState: "DISCONNECTED",
		ctx:             ctx,
		cancel:          cancel,
	}

	// Initialize audit queue
	auditQueue, err := audit.NewQueue(audit.QueueConfig{
		MaxSize:  config.AuditQueueSize,
		FilePath: config.AuditQueuePath,
		Logger:   logger,
	})
	if err != nil {
		cancel()
		return nil, fmt.Errorf("failed to create audit queue: %w", err)
	}
	c.auditQueue = auditQueue

	// Initialize audit uploader
	auditUploader, err := audit.NewUploader(audit.UploaderConfig{
		Queue:    auditQueue,
		SendFunc: c.sendMessageDirect, // Use direct send function that doesn't go through channel
		Logger:   logger,
	})
	if err != nil {
		cancel()
		return nil, fmt.Errorf("failed to create audit uploader: %w", err)
	}
	c.auditUploader = auditUploader

	// Initialize handlers with audit queue
	c.execHandler = handlers.NewExecHandler(c.sendCh, c.policyCache, logger)
	c.logHandler = handlers.NewLogHandler(c.sendCh, c.policyCache, logger)
	c.cancelHandler = handlers.NewCancelHandler(c.execHandler, c.logHandler, logger)

	return c, nil
}

// Connect establishes the gRPC connection and bidirectional stream.
func (c *Client) Connect(ctx context.Context) error {
	c.logger.Info("connecting to control plane", "addr", c.config.ControlPlaneAddr)

	// TODO: Add mTLS credentials instead of insecure
	conn, err := grpc.NewClient(c.config.ControlPlaneAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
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
	c.connectionState = "CONNECTED"
	c.reconnectAttempts = 0 // Reset reconnect counter on successful connection
	c.mu.Unlock()

	c.logger.Info("connected to control plane")
	return nil
}

// Run starts the main agent loop. This blocks until context is cancelled.
func (c *Client) Run(ctx context.Context) error {
	c.logger.Info("starting agent")

	for {
		// Attempt to connect (or reconnect)
		if err := c.connectWithBackoff(ctx); err != nil {
			// Only exit if context was cancelled
			if ctx.Err() != nil {
				c.logger.Info("agent stopping (context cancelled during connection)")
				return ctx.Err()
			}
			// Otherwise, max retries exceeded
			return fmt.Errorf("connection failed after max retries: %w", err)
		}

		// Start background goroutines
		errCh := make(chan error, 4)
		loopCtx, loopCancel := context.WithCancel(ctx)

		go c.runSendLoop(loopCtx, errCh)
		go c.runReceiveLoop(loopCtx, errCh)
		go c.runHeartbeatLoop(loopCtx, errCh)
		go c.runAuditUploaderLoop(loopCtx, errCh)

		// Wait for error or context cancellation
		var loopErr error
		select {
		case loopErr = <-errCh:
			c.logger.Warn("connection lost", "err", loopErr)
		case <-ctx.Done():
			c.logger.Info("agent stopping (context cancelled)")
			loopCancel()
			return ctx.Err()
		}

		// Cancel the loop context to stop all goroutines
		loopCancel()

		// Mark as disconnected
		c.mu.Lock()
		c.connected = false
		c.connectionState = "DISCONNECTED"
		c.mu.Unlock()

		// Close the current connection
		if c.conn != nil {
			c.conn.Close()
			c.conn = nil
		}
		c.stream = nil

		// Check if this was an explicit shutdown (context cancelled)
		if ctx.Err() != nil {
			c.logger.Info("agent stopping (context cancelled)")
			return ctx.Err()
		}

		// Otherwise, attempt to reconnect
		c.logger.Info("will attempt to reconnect to control plane")
	}
}

// Close gracefully shuts down the client.
func (c *Client) Close() error {
	c.logger.Info("closing agent client")

	c.cancel()

	c.mu.Lock()
	c.connected = false
	c.connectionState = "DISCONNECTED"
	conn := c.conn
	c.mu.Unlock()

	if conn != nil {
		if err := conn.Close(); err != nil {
			// Ignore "connection closing" errors during shutdown
			c.logger.Debug("connection close error (expected during shutdown)", "err", err)
		}
	}

	return nil
}

// connectWithBackoff attempts to connect with exponential backoff.
// Returns error only if max retries exceeded or context cancelled.
func (c *Client) connectWithBackoff(ctx context.Context) error {
	c.mu.Lock()
	c.reconnectAttempts = 0
	c.mu.Unlock()

	for {
		// Check if context was cancelled
		if ctx.Err() != nil {
			return ctx.Err()
		}

		c.mu.Lock()
		attempts := c.reconnectAttempts
		c.connectionState = "RECONNECTING"
		c.mu.Unlock()

		// Check if we've exceeded max retries (if configured)
		if c.config.ReconnectMaxRetries > 0 && attempts >= c.config.ReconnectMaxRetries {
			return fmt.Errorf("max reconnection attempts (%d) exceeded", c.config.ReconnectMaxRetries)
		}

		// Log connection attempt
		if attempts == 0 {
			c.logger.Info("attempting to connect to control plane")
		} else {
			c.logger.Info("attempting to reconnect to control plane", "attempt", attempts+1)
		}

		// Attempt to connect with a timeout for this specific attempt
		connectCtx, connectCancel := context.WithTimeout(ctx, connectionTimeout)
		err := c.Connect(connectCtx)
		connectCancel()

		if err == nil {
			// Success!
			c.logger.Info("successfully connected to control plane")
			return nil
		}

		// Connection failed, increment attempts
		c.mu.Lock()
		c.reconnectAttempts++
		attempts = c.reconnectAttempts
		c.mu.Unlock()

		c.logger.Warn("connection attempt failed", "err", err, "attempt", attempts)

		// Calculate backoff delay
		delay := c.calculateBackoff(attempts)
		c.logger.Info("waiting before next reconnection attempt", "delay", delay)

		// Wait with context awareness
		select {
		case <-time.After(delay):
			// Continue to next attempt
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// calculateBackoff calculates exponential backoff delay.
func (c *Client) calculateBackoff(attempt int) time.Duration {
	// Exponential backoff: baseDelay * 2^attempt
	delay := c.config.ReconnectBaseDelay * (1 << uint(attempt))

	// Cap at max delay
	if delay > c.config.ReconnectMaxDelay {
		delay = c.config.ReconnectMaxDelay
	}

	return delay
}

// IsConnected returns whether the client is currently connected.
func (c *Client) IsConnected() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.connected
}

// GetConnectionState returns the current connection state.
func (c *Client) GetConnectionState() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.connectionState
}

// Uptime returns how long the agent has been running.
func (c *Client) Uptime() time.Duration {
	return time.Since(c.startTime)
}

// runAuditUploaderLoop runs the audit uploader in a background goroutine.
func (c *Client) runAuditUploaderLoop(ctx context.Context, errCh chan error) {
	if err := c.auditUploader.Start(ctx); err != nil {
		// Only report error if it's not a cancellation
		if ctx.Err() == nil {
			errCh <- fmt.Errorf("audit uploader failed: %w", err)
		}
	}
}

// sendMessageDirect sends a message directly to the stream without going through the channel.
// This is used by the audit uploader to avoid circular buffering issues.
func (c *Client) sendMessageDirect(msg *agentv1.LinkMsg) error {
	c.mu.RLock()
	stream := c.stream
	c.mu.RUnlock()

	if stream == nil {
		return fmt.Errorf("stream not connected")
	}

	return stream.Send(msg)
}

// GetAuditQueueDepth returns the current audit queue depth for heartbeat reporting.
func (c *Client) GetAuditQueueDepth() int {
	return c.auditQueue.Size()
}
