package logs

import (
	"context"
	"log/slog"

	"github.com/jingxiang-z/debug-control/internal/agent/policy"
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
)

// FileTailer streams log data from files.
type FileTailer struct {
	logger      *slog.Logger
	policyCache *policy.Cache
}

// NewFileTailer creates a new file tailer.
func NewFileTailer(policyCache *policy.Cache, logger *slog.Logger) *FileTailer {
	return &FileTailer{
		logger:      logger,
		policyCache: policyCache,
	}
}

// LogResult contains the result of log streaming.
type LogResult struct {
	RequestID   string
	PolicyRev   string
	BytesSent   uint64
	Truncated   bool
	EndedReason string
	StartUnixMs int64
	EndUnixMs   int64
}

// TailFile streams logs from a file.
func (t *FileTailer) TailFile(
	ctx context.Context,
	req *agentv1.LogReq,
	chunkSender func(*commonv1.LogChunk),
) (*LogResult, error) {
	// TODO: Validate file path against policy allow_log_globs
	// TODO: Resolve symlinks and validate
	// TODO: Implement tail (last N lines)
	// TODO: Implement since (filter by timestamp)
	// TODO: Implement follow mode
	// TODO: Apply size and rate limits
	// TODO: Stream chunks with sequence numbers
	return nil, nil
}
