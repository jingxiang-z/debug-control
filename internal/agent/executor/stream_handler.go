package executor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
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

		// Check if we've hit the byte cap
		if maxBytes > 0 && totalBytes >= maxBytes {
			truncated = true
			break
		}

		// Read next chunk
		n, readErr := reader.Read(buf)
		if n > 0 {
			data := buf[:n]

			// Check if this chunk would exceed the cap
			if maxBytes > 0 && totalBytes+uint64(n) > maxBytes {
				// Truncate this chunk
				remaining := maxBytes - totalBytes
				data = buf[:remaining]
				truncated = true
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
