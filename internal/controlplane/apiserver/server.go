package apiserver

import (
	"context"
	"log/slog"

	"github.com/jingxiang-z/debug-control/internal/controlplane/dispatcher"
	apiv1 "github.com/jingxiang-z/debug-control/pkg/proto/api/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Config configures the API server.
type Config struct {
	Dispatcher *dispatcher.Dispatcher
	Logger     *slog.Logger
}

// Server hosts the CLI-facing DebugAPIService gRPC API.
// Authentication and authorization will be layered on later.
type Server struct {
	apiv1.UnimplementedDebugAPIServiceServer

	dispatcher *dispatcher.Dispatcher
	logger     *slog.Logger
}

// New creates a new Server instance.
func New(cfg Config) *Server {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{
		dispatcher: cfg.Dispatcher,
		logger:     logger.With("component", "apiserver"),
	}
}

func (s *Server) ensureDispatcher() error {
	if s.dispatcher == nil {
		return status.Error(codes.FailedPrecondition, "dispatcher not configured")
	}
	return nil
}

// ListMachines is not yet implemented.
func (s *Server) ListMachines(ctx context.Context, req *apiv1.ListMachinesReq) (*apiv1.ListMachinesRes, error) {
	return nil, status.Error(codes.Unimplemented, "ListMachines not implemented")
}

// GetMachine is not yet implemented.
func (s *Server) GetMachine(ctx context.Context, req *apiv1.GetMachineReq) (*apiv1.Machine, error) {
	return nil, status.Error(codes.Unimplemented, "GetMachine not implemented")
}

// Exec streams exec chunks/trailers from agents to the CLI.
func (s *Server) Exec(req *apiv1.ExecCommandReq, stream apiv1.DebugAPIService_ExecServer) error {
	if err := s.ensureDispatcher(); err != nil {
		return err
	}

	handle, err := s.dispatcher.DispatchExec(req)
	if err != nil {
		return err
	}

	return s.streamExecResponses(stream.Context(), handle, stream)
}

func (s *Server) streamExecResponses(ctx context.Context, handle *dispatcher.StreamHandle, stream apiv1.DebugAPIService_ExecServer) error {
	for {
		select {
		case <-ctx.Done():
			s.dispatcher.AbortRequest(handle.RequestID, ctx.Err())
			return ctx.Err()
		case event, ok := <-handle.Events:
			if !ok {
				return nil
			}
			if event.Err != nil {
				return event.Err
			}
			if chunk := event.ExecChunk; chunk != nil {
				resp := &apiv1.ExecEvent{Kind: &apiv1.ExecEvent_Chunk{Chunk: chunk}}
				if err := stream.Send(resp); err != nil {
					s.dispatcher.AbortRequest(handle.RequestID, err)
					return err
				}
			}
			if trailer := event.ExecTrailer; trailer != nil {
				resp := &apiv1.ExecEvent{Kind: &apiv1.ExecEvent_Trailer{Trailer: trailer}}
				if err := stream.Send(resp); err != nil {
					s.dispatcher.AbortRequest(handle.RequestID, err)
					return err
				}
				return nil
			}
		}
	}
}

// Logs streams log chunks/trailers from agents to the CLI.
func (s *Server) Logs(req *apiv1.LogsReq, stream apiv1.DebugAPIService_LogsServer) error {
	if err := s.ensureDispatcher(); err != nil {
		return err
	}

	handle, err := s.dispatcher.DispatchLogs(req)
	if err != nil {
		return err
	}

	return s.streamLogResponses(stream.Context(), handle, stream)
}

func (s *Server) streamLogResponses(ctx context.Context, handle *dispatcher.StreamHandle, stream apiv1.DebugAPIService_LogsServer) error {
	for {
		select {
		case <-ctx.Done():
			s.dispatcher.AbortRequest(handle.RequestID, ctx.Err())
			return ctx.Err()
		case event, ok := <-handle.Events:
			if !ok {
				return nil
			}
			if event.Err != nil {
				return event.Err
			}
			if chunk := event.LogChunk; chunk != nil {
				resp := &apiv1.LogEvent{Kind: &apiv1.LogEvent_Chunk{Chunk: chunk}}
				if err := stream.Send(resp); err != nil {
					s.dispatcher.AbortRequest(handle.RequestID, err)
					return err
				}
			}
			if trailer := event.LogTrailer; trailer != nil {
				resp := &apiv1.LogEvent{Kind: &apiv1.LogEvent_Trailer{Trailer: trailer}}
				if err := stream.Send(resp); err != nil {
					s.dispatcher.AbortRequest(handle.RequestID, err)
					return err
				}
				return nil
			}
		}
	}
}

// Cancel forwards cancellation requests to the dispatcher.
func (s *Server) Cancel(ctx context.Context, req *apiv1.CancelReq) (*apiv1.CancelRes, error) {
	if err := s.ensureDispatcher(); err != nil {
		return nil, err
	}
	if req.GetRequestId() == "" {
		return nil, status.Error(codes.InvalidArgument, "request_id is required")
	}

	accepted, err := s.dispatcher.Cancel(req.GetRequestId())
	if err != nil {
		return nil, err
	}

	return &apiv1.CancelRes{
		Accepted: accepted,
		Message:  cancelMessage(accepted),
	}, nil
}

func cancelMessage(accepted bool) string {
	if accepted {
		return "cancel forwarded to agent"
	}
	return "request not found"
}

// ListAudits is not yet implemented.
func (s *Server) ListAudits(ctx context.Context, req *apiv1.ListAuditsReq) (*apiv1.ListAuditsRes, error) {
	return nil, status.Error(codes.Unimplemented, "ListAudits not implemented")
}
