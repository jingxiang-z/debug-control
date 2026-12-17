package logs

import (
	"context"
	"errors"
	"time"

	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

const logChunkSize = 32 << 10

// LogResult contains the result of log streaming.
type LogResult struct {
	RequestID   string
	BytesSent   uint64
	Truncated   bool
	EndedReason string
	StartUnixMs int64
	EndUnixMs   int64
}

type logReader func(context.Context, *agentv1.LogRequest, func(*agentv1.LogChunk), *LogResult) error

func runStream(ctx context.Context, req *agentv1.LogRequest, send func(*agentv1.LogChunk), read logReader) (*LogResult, error) {
	result := &LogResult{RequestID: req.GetRequestId(), StartUnixMs: time.Now().UnixMilli()}
	if seconds := req.GetMaxDurationS(); seconds > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(seconds)*time.Second)
		defer cancel()
	}
	err := ctx.Err()
	if err == nil {
		err = read(ctx, req, send, result)
	}
	result.EndUnixMs = time.Now().UnixMilli()
	switch {
	case errors.Is(err, context.Canceled):
		result.EndedReason = "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		result.EndedReason = "timeout"
	case err != nil:
		result.EndedReason = "error"
		return result, err
	case req.GetMaxBytes() > 0 && result.BytesSent == req.GetMaxBytes():
		result.EndedReason = "cap_hit"
	default:
		result.EndedReason = "eof"
	}
	return result, nil
}
