package executor

import (
	"context"
	"log/slog"

	"github.com/jingxiang-z/debug-control/internal/agent/policy"
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
)

// Executor executes allow-listed commands.
type Executor struct {
	logger      *slog.Logger
	policyCache *policy.Cache
}

// New creates a new Executor.
func New(policyCache *policy.Cache, logger *slog.Logger) *Executor {
	return &Executor{
		logger:      logger,
		policyCache: policyCache,
	}
}

// ExecResult contains the result of command execution.
type ExecResult struct {
	RequestID       string
	ExitCode        int32
	Note            string
	ResolvedPath    string
	BytesStdout     uint64
	BytesStderr     uint64
	SHA256StdoutHex string
	SHA256StderrHex string
	TruncatedStdout bool
	TruncatedStderr bool
	StartUnixMs     int64
	EndUnixMs       int64
}

// Execute runs a command and streams output chunks.
func (e *Executor) Execute(
	ctx context.Context,
	req *agentv1.ExecReq,
	chunkSender func(*commonv1.ExecChunk),
) (*ExecResult, error) {
	// TODO: Get policy from cache
	// TODO: Validate command with ValidateCommand()
	// TODO: Apply timeout and output limits
	// TODO: Execute with exec.Command() (no shell)
	// TODO: Stream stdout and stderr with StreamOutput()
	// TODO: Wait for completion and capture exit code
	// TODO: Return ExecResult
	return nil, nil
}
