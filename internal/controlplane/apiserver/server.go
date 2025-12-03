package apiserver

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jingxiang-z/debug-control/internal/auth"
	"github.com/jingxiang-z/debug-control/internal/controlplane/auditlog"
	"github.com/jingxiang-z/debug-control/internal/controlplane/dispatcher"
	"github.com/jingxiang-z/debug-control/internal/controlplane/k8sclient"
	"github.com/jingxiang-z/debug-control/internal/controlplane/policy"
	apiv1 "github.com/jingxiang-z/debug-control/pkg/proto/api/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Config configures the API server.
type Config struct {
	Dispatcher     *dispatcher.Dispatcher
	MachineClient  k8sclient.MachineClient
	AuditStore     *auditlog.Store
	ExecAuthorizer policy.ExecAuthorizer
	LogsAuthorizer policy.LogsAuthorizer
	Logger         *slog.Logger
}

// Server hosts the CLI-facing DebugAPIService gRPC API.
// Authentication and authorization will be layered on later.
type Server struct {
	apiv1.UnimplementedDebugAPIServiceServer

	dispatcher     *dispatcher.Dispatcher
	machineClient  k8sclient.MachineClient
	auditStore     *auditlog.Store
	execAuthorizer policy.ExecAuthorizer
	logsAuthorizer policy.LogsAuthorizer
	logger         *slog.Logger
}

const auditWriteTimeout = 5 * time.Second

// New creates a new Server instance.
func New(cfg Config) *Server {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{
		dispatcher:     cfg.Dispatcher,
		machineClient:  cfg.MachineClient,
		auditStore:     cfg.AuditStore,
		execAuthorizer: cfg.ExecAuthorizer,
		logsAuthorizer: cfg.LogsAuthorizer,
		logger:         logger.With("component", "apiserver"),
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

	if req.GetRequestId() == "" {
		req.RequestId = uuid.NewString()
	}

	decision, err := s.authorizeExec(stream.Context(), req)
	if err != nil {
		if status.Code(err) == codes.PermissionDenied {
			s.recordDeniedExecAudit(stream.Context(), req, decision)
		}
		return err
	}

	if decision.TimeoutSec > 0 {
		req.TimeoutSec = decision.TimeoutSec
	}
	if decision.MaxOutputBytes > 0 {
		req.MaxOutputBytes = decision.MaxOutputBytes
	}

	meta := dispatcher.DispatchMetadata{
		Actor:          decision.Actor,
		ActorRole:      decision.Role,
		PolicyRevision: decision.PolicyRevision,
	}

	handle, err := s.dispatcher.DispatchExec(stream.Context(), req, meta)
	if err != nil {
		return err
	}

	return s.streamExecResponses(stream.Context(), handle, stream)
}

func (s *Server) authorizeExec(ctx context.Context, req *apiv1.ExecCommandReq) (*policy.ExecAuthorization, error) {
	if s.execAuthorizer == nil {
		return nil, status.Error(codes.FailedPrecondition, "exec authorizer not configured")
	}

	claims, _ := auth.ClaimsFromContext(ctx)
	authReq := policy.ExecRequest{
		MachineID:      req.GetMachineId(),
		Command:        req.GetCommand(),
		Args:           cloneStrings(req.GetArgs()),
		TimeoutSec:     req.GetTimeoutSec(),
		MaxOutputBytes: req.GetMaxOutputBytes(),
	}

	return s.execAuthorizer.AuthorizeExec(ctx, claims, authReq)
}

func (s *Server) authorizeLogs(ctx context.Context, req *apiv1.LogsReq) (*policy.LogsAuthorization, error) {
	if s.logsAuthorizer == nil {
		return nil, status.Error(codes.FailedPrecondition, "logs authorizer not configured")
	}

	claims, _ := auth.ClaimsFromContext(ctx)
	authReq := policy.LogsRequest{
		MachineID:    req.GetMachineId(),
		FilePath:     req.GetFilePath(),
		JournalUnit:  req.GetJournalUnit(),
		MaxBytes:     req.GetMaxBytes(),
		MaxDurationS: req.GetMaxDurationS(),
	}

	return s.logsAuthorizer.AuthorizeLogs(ctx, claims, authReq)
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

func (s *Server) recordDeniedExecAudit(ctx context.Context, req *apiv1.ExecCommandReq, decision *policy.ExecAuthorization) {
	if s.auditStore == nil || req == nil {
		return
	}

	actor := "unknown"
	if decision != nil && decision.Actor != "" {
		actor = decision.Actor
	} else if claims, ok := auth.ClaimsFromContext(ctx); ok && claims != nil {
		if val := claims.Actor(); val != "" {
			actor = val
		}
	}

	policyRev := "unknown"
	if decision != nil && decision.PolicyRevision != "" {
		policyRev = decision.PolicyRevision
	}

	now := time.Now().UTC()
	rec := auditlog.ExecRecord{
		Actor:          actor,
		Machine:        req.GetMachineId(),
		Command:        req.GetCommand(),
		Args:           cloneStrings(req.GetArgs()),
		PolicyRevision: policyRev,
		Result:         "denied",
		ExitCode:       -1,
		StartTime:      now,
		EndTime:        now,
		RecordedAt:     now,
		RequestID:      req.GetRequestId(),
	}

	writeCtx, cancel := context.WithTimeout(context.Background(), auditWriteTimeout)
	defer cancel()
	if err := s.auditStore.RecordExec(writeCtx, rec); err != nil {
		s.logger.Warn("failed to persist denied exec audit", "request_id", req.GetRequestId(), "error", err)
	}
}

func (s *Server) recordDeniedLogsAudit(ctx context.Context, req *apiv1.LogsReq, decision *policy.LogsAuthorization) {
	if s.auditStore == nil || req == nil {
		return
	}

	actor := "unknown"
	if decision != nil && decision.Actor != "" {
		actor = decision.Actor
	} else if claims, ok := auth.ClaimsFromContext(ctx); ok && claims != nil {
		if val := claims.Actor(); val != "" {
			actor = val
		}
	}

	policyRev := "unknown"
	if decision != nil && decision.PolicyRevision != "" {
		policyRev = decision.PolicyRevision
	}

	source := ""
	if req.GetFilePath() != "" {
		source = "file:" + req.GetFilePath()
	} else if req.GetJournalUnit() != "" {
		source = "journal:" + req.GetJournalUnit()
	}

	now := time.Now().UTC()
	rec := auditlog.LogRecord{
		Actor:            actor,
		Machine:          req.GetMachineId(),
		Source:           source,
		PolicyRevision:   policyRev,
		Result:           "denied",
		BytesTransferred: 0,
		StartTime:        now,
		EndTime:          now,
		RecordedAt:       now,
		RequestID:        req.GetRequestId(),
	}

	writeCtx, cancel := context.WithTimeout(context.Background(), auditWriteTimeout)
	defer cancel()
	if err := s.auditStore.RecordLog(writeCtx, rec); err != nil {
		s.logger.Warn("failed to persist denied logs audit", "request_id", req.GetRequestId(), "error", err)
	}
}

// Logs streams log chunks/trailers from agents to the CLI.
func (s *Server) Logs(req *apiv1.LogsReq, stream apiv1.DebugAPIService_LogsServer) error {
	if err := s.ensureDispatcher(); err != nil {
		return err
	}

	if req.GetRequestId() == "" {
		req.RequestId = uuid.NewString()
	}

	decision, err := s.authorizeLogs(stream.Context(), req)
	if err != nil {
		if status.Code(err) == codes.PermissionDenied {
			s.recordDeniedLogsAudit(stream.Context(), req, decision)
		}
		return err
	}

	// Apply authorized limits
	if decision.MaxBytes > 0 {
		req.MaxBytes = decision.MaxBytes
	}
	if decision.MaxDurationS > 0 {
		req.MaxDurationS = decision.MaxDurationS
	}

	meta := dispatcher.DispatchMetadata{
		Actor:          decision.Actor,
		ActorRole:      decision.Role,
		PolicyRevision: decision.PolicyRevision,
	}

	handle, err := s.dispatcher.DispatchLogs(stream.Context(), req, meta)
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

func cloneStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

func (s *Server) ListAudits(ctx context.Context, req *apiv1.ListAuditsReq) (*apiv1.ListAuditsRes, error) {
	if s.auditStore == nil {
		return nil, status.Error(codes.FailedPrecondition, "audit store not configured")
	}

	offset, err := parsePageToken(req.GetPageToken())
	if err != nil {
		return nil, err
	}

	pageSize := clampPageSize(req.GetPageSize())

	if req.GetAction() != "" && req.GetAction() != "exec" && req.GetAction() != "logs" {
		return nil, status.Errorf(codes.InvalidArgument, "unsupported action %q", req.GetAction())
	}

	records, err := s.auditStore.List(ctx, auditlog.ListParams{
		Actor:   req.GetActor(),
		Machine: req.GetMachineId(),
		Action:  req.GetAction(),
		Limit:   int(pageSize) + 1, // fetch one extra to determine next page token
		Offset:  offset,
	})
	if err != nil {
		s.logger.Error("failed to list audit records", "error", err)
		return nil, status.Errorf(codes.Internal, "failed to list audit records: %v", err)
	}

	nextToken := ""
	if len(records) > int(pageSize) {
		nextToken = fmt.Sprintf("%d", offset+int(pageSize))
		records = records[:pageSize]
	}

	res := &apiv1.ListAuditsRes{
		Audits:        make([]*apiv1.AuditRecord, 0, len(records)),
		NextPageToken: nextToken,
	}

	for _, rec := range records {
		res.Audits = append(res.Audits, convertAuditRecord(rec))
	}

	return res, nil
}

func clampPageSize(reqSize uint32) uint32 {
	switch {
	case reqSize == 0:
		return 50
	case reqSize > 500:
		return 500
	default:
		return reqSize
	}
}

func parsePageToken(token string) (int, error) {
	if token == "" {
		return 0, nil
	}
	offset, err := strconv.Atoi(token)
	if err != nil || offset < 0 {
		return 0, status.Errorf(codes.InvalidArgument, "invalid page token %q", token)
	}
	return offset, nil
}

func convertAuditRecord(entry auditlog.AuditEntry) *apiv1.AuditRecord {
	record := &apiv1.AuditRecord{
		Id:                entry.ID,
		Actor:             entry.Actor,
		MachineId:         entry.Machine,
		Action:            entry.Action,
		Command:           entry.Command,
		Args:              entry.Args,
		Source:            entry.Source,
		PolicyRev:         entry.PolicyRevision,
		Result:            entry.Result,
		Bytes:             uint64(max64(entry.BytesTransferred)),
		StartTs:           timestamppb.New(entry.StartTime),
		EndTs:             timestamppb.New(entry.EndTime),
		RecordedTs:        timestamppb.New(entry.RecordedAt),
		RequestId:         entry.RequestID,
		CancellationActor: entry.CancellationActor,
		OriginalActor:     entry.OriginalActor,
	}
	if entry.ExitCode != nil {
		record.ExitCode = *entry.ExitCode
	}
	if entry.TimeToKillMs != nil {
		record.TimeToKillMs = uint32(max32(*entry.TimeToKillMs))
	}
	return record
}

func max64(val int64) int64 {
	if val < 0 {
		return 0
	}
	return val
}

func max32(val int32) int32 {
	if val < 0 {
		return 0
	}
	return val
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
