package executor

import (
	"context"
	"io"

	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
)

// StreamOutput reads from reader and sends chunks via callback.
// Returns total bytes, SHA-256 hex digest, truncated flag, and error.
func StreamOutput(
	ctx context.Context,
	reader io.Reader,
	requestID string,
	stream commonv1.ExecStream,
	maxBytes uint64,
	chunkSender func(*commonv1.ExecChunk),
) (totalBytes uint64, sha256Hex string, truncated bool, err error) {
	// TODO: Read in 4KB chunks
	// TODO: Calculate SHA-256 on the fly
	// TODO: Track sequence numbers
	// TODO: Check maxBytes and set truncated flag
	// TODO: Call chunkSender for each chunk
	return 0, "", false, nil
}

