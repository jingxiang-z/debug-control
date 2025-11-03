package client

import (
	"context"
	"errors"
	"io"

	"github.com/jingxiang-z/debug-control/internal/agent/audit"
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// runSendLoop sends messages from the send channel to the control plane.
func (c *Client) runSendLoop(ctx context.Context, errCh chan error) {
	c.logger.Debug("send loop started")
	defer c.logger.Debug("send loop stopped")

	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-c.sendCh:
			if msg == nil {
				continue
			}

			if err := c.stream.Send(msg); err != nil {
				c.logger.Error("failed to send message", "err", err)

				// If this is an audit trailer (ExecTrailer or LogTrailer), buffer it
				if c.isAuditTrailer(msg) {
					c.logger.Warn("buffering audit trailer due to send failure")
					if bufferErr := c.bufferAuditTrailer(msg); bufferErr != nil {
						c.logger.Error("failed to buffer audit trailer", "err", bufferErr)
					}
				}

				// Terminate the send loop on any send error
				errCh <- err
				return
			}
		}
	}
}

// isAuditTrailer checks if a message is an audit trailer that should be buffered.
func (c *Client) isAuditTrailer(msg *agentv1.LinkMsg) bool {
	return msg.GetExecTrailer() != nil || msg.GetLogTrailer() != nil
}

// bufferAuditTrailer adds an audit trailer to the queue for later retry.
func (c *Client) bufferAuditTrailer(msg *agentv1.LinkMsg) error {
	var record *audit.Record

	if execTrailer := msg.GetExecTrailer(); execTrailer != nil {
		record = &audit.Record{
			ID:          execTrailer.GetRequestId(),
			Type:        audit.RecordTypeExec,
			ExecTrailer: execTrailer,
		}
	} else if logTrailer := msg.GetLogTrailer(); logTrailer != nil {
		record = &audit.Record{
			ID:         logTrailer.GetRequestId(),
			Type:       audit.RecordTypeLog,
			LogTrailer: logTrailer,
		}
	}

	if record == nil {
		return nil
	}

	return c.auditQueue.Enqueue(record)
}

// runReceiveLoop receives messages from the control plane and routes them to handlers.
func (c *Client) runReceiveLoop(ctx context.Context, errCh chan error) {
	c.logger.Debug("receive loop started")
	defer c.logger.Debug("receive loop stopped")

	for {
		select {
		case <-ctx.Done():
			return
		default:
			// Continue to receive
		}

		msg, err := c.stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) || status.Code(err) == codes.Canceled {
				c.logger.Info("stream closed by control plane")
				errCh <- err
				return
			}
			c.logger.Error("stream receive failed", "err", err)
			errCh <- err
			return
		}

		if err := c.handleIncomingMessage(msg); err != nil {
			c.logger.Error("failed to handle message", "err", err)
			// Don't terminate on handler errors, just log them
		}
	}
}

// handleIncomingMessage routes incoming messages to the appropriate handler.
func (c *Client) handleIncomingMessage(msg *agentv1.LinkMsg) error {
	switch {
	case msg.GetExecReq() != nil:
		return c.execHandler.HandleExecReq(c.ctx, msg.GetExecReq())

	case msg.GetLogReq() != nil:
		return c.logHandler.HandleLogReq(c.ctx, msg.GetLogReq())

	case msg.GetCancelReq() != nil:
		return c.cancelHandler.HandleCancelReq(msg.GetCancelReq())

	case msg.GetPolicyUpdate() != nil:
		return c.handlePolicyUpdate(msg.GetPolicyUpdate())

	default:
		c.logger.Warn("received unhandled message type")
		return nil
	}
}

// handlePolicyUpdate processes policy updates pushed from the control plane.
func (c *Client) handlePolicyUpdate(policy *agentv1.PolicyUpdate) error {
	c.logger.Info("received policy update", "revision", policy.GetRevision())

	if err := c.policyCache.Update(policy); err != nil {
		c.logger.Error("failed to update policy cache", "err", err)
		return err
	}

	c.mu.Lock()
	c.lastPolicy = policy.GetRevision()
	c.mu.Unlock()

	c.logger.Info("policy updated",
		"revision", policy.GetRevision(),
		"deny_all", policy.GetDenyAll(),
		"allow_commands", len(policy.GetAllowCommands()),
	)

	return nil
}

// sendMessage queues a message to be sent to the control plane.
func (c *Client) sendMessage(msg *agentv1.LinkMsg) error {
	select {
	case c.sendCh <- msg:
		return nil
	case <-c.ctx.Done():
		return c.ctx.Err()
	}
}
