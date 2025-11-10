package apiserver

import (
	"context"
	"log/slog"

	"github.com/jingxiang-z/debug-control/internal/controlplane/dispatcher"
	"github.com/jingxiang-z/debug-control/internal/controlplane/k8sclient"
	apiv1 "github.com/jingxiang-z/debug-control/pkg/proto/api/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Config configures the API server.
type Config struct {
	Dispatcher    *dispatcher.Dispatcher
	MachineClient k8sclient.MachineClient
	Logger        *slog.Logger
}

// Server hosts the CLI-facing DebugAPIService gRPC API.
// Authentication and authorization will be layered on later.
type Server struct {
	apiv1.UnimplementedDebugAPIServiceServer

	dispatcher    *dispatcher.Dispatcher
	machineClient k8sclient.MachineClient
	logger        *slog.Logger
}

// New creates a new Server instance.
func New(cfg Config) *Server {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{
		dispatcher:    cfg.Dispatcher,
		machineClient: cfg.MachineClient,
		logger:        logger.With("component", "apiserver"),
	}
}

func (s *Server) ensureDispatcher() error {
	if s.dispatcher == nil {
		return status.Error(codes.FailedPrecondition, "dispatcher not configured")
	}
	return nil
}

// ListMachines returns a list of machines matching the query criteria.
func (s *Server) ListMachines(ctx context.Context, req *apiv1.ListMachinesReq) (*apiv1.ListMachinesRes, error) {
	if s.machineClient == nil {
		return nil, status.Error(codes.FailedPrecondition, "machine client not configured")
	}

	// Build list options
	opts := k8sclient.ListOptions{
		LabelSelector: req.GetLabelSelector(),
		Continue:      req.GetPageToken(),
	}

	// Set default page size if not specified
	pageSize := req.GetPageSize()
	if pageSize == 0 {
		pageSize = 50 // default page size
	} else if pageSize > 1000 {
		pageSize = 1000 // max page size
	}
	opts.Limit = int64(pageSize)

	// List machines from k8s
	machineList, err := s.machineClient.List(ctx, opts)
	if err != nil {
		s.logger.Error("failed to list machines", "error", err, "selector", req.GetLabelSelector())
		return nil, status.Errorf(codes.Internal, "failed to list machines: %v", err)
	}

	// Filter by free text query if provided
	machines := machineList.Items
	if req.GetQ() != "" {
		machines = filterByQuery(machines, req.GetQ())
	}

	s.logger.Debug("listed machines", "count", len(machines), "selector", req.GetLabelSelector())

	return &apiv1.ListMachinesRes{
		Machines:      k8sclient.ToProtoList(machines),
		NextPageToken: machineList.Continue,
	}, nil
}

// GetMachine retrieves a single machine by name.
func (s *Server) GetMachine(ctx context.Context, req *apiv1.GetMachineReq) (*apiv1.Machine, error) {
	if s.machineClient == nil {
		return nil, status.Error(codes.FailedPrecondition, "machine client not configured")
	}

	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "machine name is required")
	}

	machine, err := s.machineClient.Get(ctx, req.GetName())
	if err != nil {
		s.logger.Error("failed to get machine", "name", req.GetName(), "error", err)
		// Check if it's a not found error
		if isNotFound(err) {
			return nil, status.Errorf(codes.NotFound, "machine %q not found", req.GetName())
		}
		return nil, status.Errorf(codes.Internal, "failed to get machine: %v", err)
	}

	s.logger.Debug("retrieved machine", "name", machine.Name, "phase", machine.Status.Phase)
	return machine.ToProto(), nil
}

// Exec streams exec chunks/trailers from agents to the CLI.
func (s *Server) Exec(req *apiv1.ExecCommandReq, stream apiv1.DebugAPIService_ExecServer) error {
	if err := s.ensureDispatcher(); err != nil {
		return err
	}

	handle, err := s.dispatcher.DispatchExec(stream.Context(), req)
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

	handle, err := s.dispatcher.DispatchLogs(stream.Context(), req)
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

// filterByQuery filters machines by free text query.
// The query matches against machine name and label values.
func filterByQuery(machines []k8sclient.Machine, query string) []k8sclient.Machine {
	if query == "" {
		return machines
	}

	filtered := make([]k8sclient.Machine, 0, len(machines))
	for _, machine := range machines {
		// Match against name
		if contains(machine.Name, query) {
			filtered = append(filtered, machine)
			continue
		}

		// Match against label values
		for _, value := range machine.Labels {
			if contains(value, query) {
				filtered = append(filtered, machine)
				break
			}
		}
	}

	return filtered
}

// contains checks if s contains substr (case-insensitive).
func contains(s, substr string) bool {
	// Simple case-insensitive substring match
	// Could use strings.Contains with strings.ToLower for case-insensitive
	return len(s) >= len(substr) && matchesSubstring(s, substr)
}

func matchesSubstring(s, substr string) bool {
	if substr == "" {
		return true
	}
	for i := 0; i <= len(s)-len(substr); i++ {
		if caseInsensitiveEqual(s[i:i+len(substr)], substr) {
			return true
		}
	}
	return false
}

func caseInsensitiveEqual(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

// isNotFound checks if an error is a Kubernetes NotFound error.
func isNotFound(err error) bool {
	if err == nil {
		return false
	}
	// Check if the error message contains "not found"
	// This is a simple heuristic; ideally we'd use apierrors.IsNotFound
	errMsg := err.Error()
	return contains(errMsg, "not found")
}
