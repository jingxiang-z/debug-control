package client

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jingxiang-z/sreplane/internal/agent/audit"
	"github.com/jingxiang-z/sreplane/internal/agent/handlers"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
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
	defaultAuditQueuePath = "/var/lib/sred/audit.queue"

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
	DialOptions         []grpc.DialOption
}

// Client manages the agent's connection to the control plane.
type Client struct {
	config Config
	logger *slog.Logger

	// gRPC connection and stream
	conn   *grpc.ClientConn
	stream agentv1.AgentService_StreamClient

	// Communication channels
	sendCh chan *agentv1.LinkMsg

	// Audit log management
	auditQueue *audit.Queue
	ops        *handlers.Operations

	// State tracking
	mu                sync.RWMutex
	connected         bool
	connectionState   string // CONNECTED, DISCONNECTED, RECONNECTING
	startTime         time.Time
	reconnectAttempts int // Current consecutive reconnect attempts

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
	if len(config.DialOptions) == 0 {
		config.DialOptions = []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		}
	}

	ctx, cancel := context.WithCancel(context.Background())

	c := &Client{
		config:          config,
		logger:          logger.With("component", "agent-client", "machine", config.MachineID),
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

	c.ops = handlers.New(c.sendCh, c.logger, c.auditQueue)
	return c, nil
}

// Connect establishes the gRPC connection and bidirectional stream.
func (c *Client) Connect(ctx context.Context) error {
	c.logger.Info("connecting to control plane", "addr", c.config.ControlPlaneAddr)

	// TODO: Add mTLS credentials instead of insecure
	dialOpts := append([]grpc.DialOption(nil), c.config.DialOptions...)
	conn, err := grpc.NewClient(c.config.ControlPlaneAddr, dialOpts...)
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}

	client := agentv1.NewAgentServiceClient(conn)

	// Attach machine-id metadata to stream context
	md := metadata.New(map[string]string{
		"machine-id": c.config.MachineID,
	})
	streamCtx := metadata.NewOutgoingContext(c.ctx, md)

	// Establish bidirectional stream
	// Bound connection setup without inheriting the dial deadline on the live stream.
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	stream, err := client.Stream(streamCtx)
	if !stop() {
		return ctx.Err()
	}
	if err != nil {
		conn.Close()
		return fmt.Errorf("failed to create stream: %w", err)
	}

	c.mu.Lock()
	c.conn = conn
	c.stream = stream
	c.connected = true
	c.connectionState = "CONNECTED"
	c.reconnectAttempts = 0 // Reset reconnect counter on successful connection
	c.mu.Unlock()

	c.logger.Info("connected to control plane")
	return nil
}

// Run starts the main agent loop. This blocks until context is cancelled.
func (c *Client) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.ctx, cancel)
	defer stop()

	// Disk recovery must keep running while there is no agent session.
	var persistence sync.WaitGroup
	persistence.Go(func() { c.runAuditPersistence(ctx) })
	defer func() {
		cancel()
		persistence.Wait()
		c.flushAuditQueue()
	}()
	failures := 0
	for {
		if err := c.connectWithBackoff(ctx); err != nil {
			return err
		}
		started := time.Now()
		session, end := context.WithCancel(ctx)
		errs := make(chan error, 4)
		var loops sync.WaitGroup
		loops.Go(func() { c.runHeartbeatLoop(session, errs) })
		loops.Go(func() { c.runSendLoop(session, errs) })
		loops.Go(func() { c.runReceiveLoop(session, errs) })
		loops.Go(func() { c.runAuditUploaderLoop(session, errs) })
		select {
		case <-ctx.Done():
		case err := <-errs:
			c.logger.Warn("agent session ended", "err", err)
		}
		end()
		c.mu.Lock()
		conn := c.conn
		c.connected = false
		c.connectionState = "DISCONNECTED"
		c.mu.Unlock()
		conn.Close()
		loops.Wait()
		c.ops.Wait()
		c.mu.Lock()
		c.conn = nil
		c.stream = nil
		c.mu.Unlock()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// A fresh mailbox prevents buffered chunks crossing sessions.
		c.sendCh = make(chan *agentv1.LinkMsg, sendChannelBufferSize)
		c.ops = handlers.New(c.sendCh, c.logger, c.auditQueue)
		if time.Since(started) >= c.config.HeartbeatInterval {
			failures = 0
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(c.calculateBackoff(failures)):
		}
		failures++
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
	delay := c.config.ReconnectBaseDelay
	for range attempt {
		if delay >= c.config.ReconnectMaxDelay/2 {
			return c.config.ReconnectMaxDelay
		}
		delay *= 2
	}
	return min(delay, c.config.ReconnectMaxDelay)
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

func (c *Client) runAuditPersistence(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.flushAuditQueue()
		}
	}
}

func (c *Client) flushAuditQueue() {
	if err := c.auditQueue.Flush(); err != nil {
		c.logger.Warn("retrying audit queue persistence failed", "err", err)
	}
}

// runAuditUploaderLoop runs the audit uploader in a background goroutine.
func (c *Client) runAuditUploaderLoop(ctx context.Context, errCh chan error) {
	u, err := audit.NewUploader(audit.UploaderConfig{Queue: c.auditQueue, Logger: c.logger, SendFunc: func(m *agentv1.LinkMsg) error { return c.sendMessage(ctx, m) }})
	if err == nil {
		err = u.Start(ctx)
	}
	if err != nil && ctx.Err() == nil {
		errCh <- err
	}
}

func (c *Client) GetAuditQueueDepth() int {
	return c.auditQueue.Size()
}
