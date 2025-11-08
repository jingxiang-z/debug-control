package executor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"

	aglimiter "github.com/jingxiang-z/debug-control/internal/agent/limiter"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
)

// StreamOutput reads from reader and sends chunks via callback.
// Returns total bytes, SHA-256 hex digest, truncated flag, and error.
func StreamOutput(
	ctx context.Context,
	reader io.Reader,
	requestID string,
	stream commonv1.ExecStream,
	sizeLimiter *aglimiter.SizeLimiter,
	chunkSender func(*commonv1.ExecChunk),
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
			data := buf[:n]

			// Apply shared limiter if configured
			if sizeLimiter != nil {
				allowed, limitHit := sizeLimiter.Consume(len(data))
				if allowed == 0 {
					truncated = true
					break
				}
				if allowed < len(data) {
					data = data[:allowed]
					truncated = true
				}
				if limitHit {
					totalBytes += uint64(len(data))
					hasher.Write(data)
					chunk := &commonv1.ExecChunk{
						RequestId: requestID,
						Stream:    stream,
						Data:      data,
						Seq:       seq,
					}
					chunkSender(chunk)
					seq++
					break
				}
			}

			totalBytes += uint64(len(data))
			hasher.Write(data)

			// Send chunk
			chunk := &commonv1.ExecChunk{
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
