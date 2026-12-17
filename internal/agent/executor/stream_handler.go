package executor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"

	aglimiter "github.com/jingxiang-z/sreplane/internal/agent/limiter"
	agentv1 "github.com/jingxiang-z/sreplane/internal/proto/v1"
)

// StreamOutput reads from reader and sends chunks via callback.
// Returns total bytes, SHA-256 hex digest, truncated flag, and error.
func StreamOutput(
	ctx context.Context,
	reader io.Reader,
	requestID string,
	stream agentv1.ExecStream,
	sizeLimiter *aglimiter.SizeLimiter,
	chunkSender func(*agentv1.ExecChunk),
) (totalBytes uint64, sha256Hex string, truncated bool, err error) {
	hasher := sha256.New()
	buf := make([]byte, 32*1024) // 32 KiB chunks
	var seq uint64

	for {
		// Check context cancellation
		select {
		case <-ctx.Done():
			return totalBytes, hex.EncodeToString(hasher.Sum(nil)), truncated, ctx.Err()
		default:
		}

		// Read next chunk
		n, readErr := reader.Read(buf)
		if n > 0 {
			// A full budget can still be an exact fit. Only discarded bytes
			// indicate truncation, including on a subsequent read.
			allowed := n
			if sizeLimiter != nil {
				allowed, _ = sizeLimiter.Consume(n)
			}
			truncated = allowed < n
			if allowed == 0 {
				break
			}
			// The asynchronous writer may still own this chunk on the next read.
			data := bytes.Clone(buf[:allowed])
			totalBytes += uint64(len(data))
			hasher.Write(data)

			// Send chunk
			chunk := &agentv1.ExecChunk{
				RequestId: requestID,
				Stream:    stream,
				Data:      data,
				Seq:       seq,
			}
			chunkSender(chunk)
			seq++

			if truncated {
				break
			}
		}

		if readErr != nil {
			if readErr == io.EOF {
				break
			}
			return totalBytes, "", truncated, readErr
		}
	}

	// Compute final hash
	sha256Hex = hex.EncodeToString(hasher.Sum(nil))
	return totalBytes, sha256Hex, truncated, nil
}
