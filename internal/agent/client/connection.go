package client

import (
	"context"
	"errors"
	"io"

	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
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

				// Terminate the send loop on any send error
				errCh <- err
				return
			}
		}
	}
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

		if err := c.handleIncomingMessage(ctx, msg); err != nil {
			c.logger.Error("failed to handle message", "err", err)
			// Don't terminate on handler errors, just log them
		}
	}
}

// handleIncomingMessage processes messages received from the control plane.
func (c *Client) handleIncomingMessage(ctx context.Context, msg *agentv1.LinkMsg) error {
	if req := msg.GetExecRequest(); req != nil && req.MachineId != c.config.MachineID {
		return c.rejectTarget(ctx, req.RequestId)
	}
	if req := msg.GetLogRequest(); req != nil && req.MachineId != c.config.MachineID {
		return c.rejectTarget(ctx, req.RequestId)
	}
	switch {
	case msg.GetExecRequest() != nil:
		return c.ops.HandleExecRequest(ctx, msg.GetExecRequest())

	case msg.GetLogRequest() != nil:
		return c.ops.HandleLogRequest(ctx, msg.GetLogRequest())

	case msg.GetCancelRequest() != nil:
		return c.ops.Cancel(msg.GetCancelRequest().GetRequestId())
	case msg.GetAuditAck() != nil:
		return c.auditQueue.Acknowledge(msg.GetAuditAck().GetAuditId())

	default:
		c.logger.Warn("received unhandled message type")
		return nil
	}
}

// sendMessage queues a message to be sent to the control plane.
func (c *Client) sendMessage(ctx context.Context, msg *agentv1.LinkMsg) error {
	select {
	case c.sendCh <- msg:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) rejectTarget(ctx context.Context, id string) error {
	return c.sendMessage(ctx, &agentv1.LinkMsg{Kind: &agentv1.LinkMsg_Ack{Ack: &agentv1.Ack{RequestId: id, Reason: "MACHINE_ID_MISMATCH"}}})
}
