package audit

import (
	"context"
)

// Uploader periodically uploads audit records to control plane.
type Uploader struct {
	queue *Queue
}

// NewUploader creates a new audit uploader.
func NewUploader(queue *Queue) *Uploader {
	return &Uploader{
		queue: queue,
	}
}

// Start begins the periodic upload loop.
func (u *Uploader) Start(ctx context.Context) error {
	// TODO: Ticker every 30s
	// TODO: Dequeue batch of records
	// TODO: Upload to control plane (protocol TBD)
	// TODO: Retry with backoff on failure
	return nil
}

