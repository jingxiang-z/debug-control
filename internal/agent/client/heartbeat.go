package client

import (
	"context"
	"time"

	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

// runHeartbeatLoop periodically sends status/heartbeat messages to the control plane.
func (c *Client) runHeartbeatLoop(ctx context.Context, errCh chan error) {
	c.logger.Debug("heartbeat loop started")
	defer c.logger.Debug("heartbeat loop stopped")

	ticker := time.NewTicker(c.config.HeartbeatInterval)
	defer ticker.Stop()

	// Send initial heartbeat immediately
	if err := c.sendHeartbeat(ctx); err != nil {
		c.logger.Warn("failed to send initial heartbeat", "err", err)
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := c.sendHeartbeat(ctx); err != nil {
				c.logger.Warn("failed to send heartbeat", "err", err)
				// Don't terminate on heartbeat failures
			}
		}
	}
}

// sendHeartbeat constructs and sends a status message.
func (c *Client) sendHeartbeat(ctx context.Context) error {
	// Get connection state
	connState := c.GetConnectionState()

	// Determine health based on connection state
	health := "HEALTHY"
	switch connState {
	case "RECONNECTING":
		health = "DEGRADED"
	case "DISCONNECTED":
		health = "UNHEALTHY"
	}

	status := &agentv1.Status{
		MachineId:    c.config.MachineID,
		Health:       health,
		UptimeS:      uint32(c.Uptime().Seconds()),
		AuditQ:       uint32(c.GetAuditQueueDepth()),
		AgentVersion: c.config.AgentVersion,
	}

	msg := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_Status{
			Status: status,
		},
	}

	c.logger.Debug("sending heartbeat",
		"health", health,
		"connection_state", connState,
		"uptime_s", status.UptimeS,
	)

	return c.sendMessage(ctx, msg)
}
