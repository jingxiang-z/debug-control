package v1

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jingxiang-z/sreplane/internal/openapi/v1"
)

// ExecOptions specifies a command and its argument vector without shell expansion.
type ExecOptions struct {
	Command        string
	Args           []string
	OperationID    string
	TimeoutSeconds int
	MaxOutputBytes int64
}

// LogOptions selects one file or journal unit. A zero Since omits the start time.
type LogOptions struct {
	FilePath, JournalUnit, OperationID string
	Tail                               int
	Since                              time.Time
	Follow                             bool
	MaxDurationSeconds                 int
	MaxBytes                           int
}

func optional[T comparable](v T) *T {
	var zero T
	if v == zero {
		return nil
	}
	return &v
}

func acceptStream(_ context.Context, r *http.Request) error {
	r.Header.Set("Accept", "text/event-stream, application/json")
	return nil
}

// Exec starts one command. Close the returned stream when finished.
func (c *Client) Exec(ctx context.Context, machineID string, o ExecOptions) (*Stream, error) {
	if !validPathID(machineID) {
		return nil, errors.New("invalid machine ID")
	}
	if o.Command == "" || o.TimeoutSeconds < 0 || o.MaxOutputBytes < 0 {
		return nil, errors.New("invalid command or limits")
	}
	body := openapi.ExecBody{Command: o.Command, OperationId: optional(o.OperationID), TimeoutSeconds: optional(o.TimeoutSeconds), MaxOutputBytes: optional(o.MaxOutputBytes)}
	if len(o.Args) > 0 {
		body.Args = &o.Args
	}
	resp, err := c.api.ExecCommand(ctx, machineID, body, acceptStream)
	if err != nil {
		return nil, err
	}
	return newStream(resp, true)
}

// Logs opens a snapshot or a live stream. Closing it stops log collection.
func (c *Client) Logs(ctx context.Context, machineID string, o LogOptions) (*Stream, error) {
	if !validPathID(machineID) {
		return nil, errors.New("invalid machine ID")
	}
	if (o.FilePath == "") == (o.JournalUnit == "") {
		return nil, errors.New("specify exactly one file or journal unit")
	}
	if o.FilePath != "" && !o.Since.IsZero() {
		return nil, errors.New("since requires a journal unit")
	}
	if o.Tail < 0 || o.MaxDurationSeconds < 0 || o.MaxBytes < 0 {
		return nil, errors.New("negative log limit")
	}
	p := &openapi.GetLogsParams{
		File: optional(o.FilePath), Unit: optional(o.JournalUnit), OperationId: optional(o.OperationID),
		Tail: optional(o.Tail), Follow: optional(o.Follow), MaxDurationSeconds: optional(o.MaxDurationSeconds), MaxBytes: optional(o.MaxBytes),
	}
	if !o.Since.IsZero() {
		p.Since = optional(o.Since.Format(time.RFC3339Nano))
	}
	resp, err := c.api.GetLogs(ctx, machineID, p, acceptStream)
	if err != nil {
		return nil, err
	}
	return newStream(resp, false)
}

// Cancellation confirms forwarding. The original stream reports the outcome.
type Cancellation struct {
	ID       string `json:"id"`
	Accepted bool   `json:"accepted"`
}

func (c *Client) Cancel(ctx context.Context, operationID string) (*Cancellation, error) {
	if !validPathID(operationID) {
		return nil, errors.New("invalid operation ID")
	}
	r, err := c.api.CancelOperationWithResponse(ctx, operationID)
	if err != nil {
		return nil, err
	}
	if r.JSON202 == nil {
		return nil, responseError(r.StatusCode(), r.JSON400, r.JSON401, r.JSON403, r.JSON404, r.JSON503)
	}
	return &Cancellation{ID: r.JSON202.Id, Accepted: r.JSON202.Accepted}, nil
}
