package client

import (
	"time"

	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
)

// runHeartbeatLoop periodically sends status/heartbeat messages to the control plane.
func (c *Client) runHeartbeatLoop(errCh chan error) {
	c.logger.Debug("heartbeat loop started")
	defer c.logger.Debug("heartbeat loop stopped")

	ticker := time.NewTicker(c.config.HeartbeatInterval)
	defer ticker.Stop()

	// Send initial heartbeat immediately
	if err := c.sendHeartbeat(); err != nil {
		c.logger.Warn("failed to send initial heartbeat", "err", err)
	}

	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			if err := c.sendHeartbeat(); err != nil {
				c.logger.Warn("failed to send heartbeat", "err", err)
				// Don't terminate on heartbeat failures
			}
		}
	}
}

// sendHeartbeat constructs and sends a status message.
func (c *Client) sendHeartbeat() error {
	policyRev := c.policyCache.GetRevision()
	if policyRev == "" {
		policyRev = "v0" // Sealed state
	}

	// Determine policy state
	policyState := "SEALED"
	health := "STALE"
	if c.policyCache.GetRevision() != "" {
		if c.policyCache.IsStale() {
			policyState = "STALE"
			health = "DEGRADED"
		} else {
			policyState = "UNSEALED"
			health = "READY"
		}
	}

	status := &agentv1.Status{
		MachineId:    c.config.MachineID,
		PolicyRev:    policyRev,
		PolicyState:  policyState,
		Health:       health,
		UptimeS:      uint32(c.Uptime().Seconds()),
		AuditQ:       0, // TODO: Report actual audit queue depth
		AgentVersion: c.config.AgentVersion,
	}

	msg := &agentv1.LinkMsg{
		Kind: &agentv1.LinkMsg_Status{
			Status: status,
		},
	}

	c.logger.Debug("sending heartbeat",
		"policy_rev", policyRev,
		"health", health,
		"uptime_s", status.UptimeS,
	)

	return c.sendMessage(msg)
}
