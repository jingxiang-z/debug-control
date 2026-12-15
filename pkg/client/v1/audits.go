package v1

import (
	"context"
	"errors"
	"time"

	"github.com/jingxiang-z/sreplane/internal/openapi/v1"
)

// AuditRecord describes one recorded operation. ID identifies the audit row.
type AuditRecord struct {
	ID                string    `json:"id"`
	OperationID       string    `json:"operationId"`
	MachineID         string    `json:"machineId"`
	Actor             string    `json:"actor"`
	Action            string    `json:"action"`
	Command           string    `json:"command,omitempty"`
	Args              []string  `json:"args,omitempty"`
	Source            string    `json:"source,omitempty"`
	Result            string    `json:"result"`
	ExitCode          *int32    `json:"exitCode,omitempty"`
	BytesTransferred  int64     `json:"bytesTransferred"`
	StartTime         time.Time `json:"startTime"`
	EndTime           time.Time `json:"endTime"`
	RecordedAt        time.Time `json:"recordedAt"`
	CancellationActor string    `json:"cancellationActor,omitempty"`
	OriginalActor     string    `json:"originalActor,omitempty"`
	TimeToKillMs      *int32    `json:"timeToKillMs,omitempty"`
}

type AuditPage struct {
	Items         []AuditRecord `json:"items"`
	NextPageToken string        `json:"nextPageToken"`
}

// ListAuditsOptions selects a page of audit records using exact filters.
type ListAuditsOptions struct {
	Actor     string
	MachineID string
	Action    string
	PageSize  int
	PageToken string
}

func valueOrZero[T any](p *T) T {
	if p != nil {
		return *p
	}
	var zero T
	return zero
}

func auditRecord(r openapi.AuditRecord) AuditRecord {
	return AuditRecord{
		ID: r.Id, OperationID: r.OperationId, MachineID: r.MachineId, Actor: r.Actor, Action: r.Action,
		Command: valueOrZero(r.Command), Args: valueOrZero(r.Args), Source: valueOrZero(r.Source),
		Result: r.Result, ExitCode: r.ExitCode, BytesTransferred: r.BytesTransferred,
		StartTime: r.StartTime, EndTime: r.EndTime, RecordedAt: r.RecordedAt,
		CancellationActor: valueOrZero(r.CancellationActor), OriginalActor: valueOrZero(r.OriginalActor), TimeToKillMs: r.TimeToKillMs,
	}
}

// ListAudits retrieves one page, newest first.
func (c *Client) ListAudits(ctx context.Context, opts ListAuditsOptions) (*AuditPage, error) {
	if opts.PageSize < 0 {
		return nil, errors.New("page size cannot be negative")
	}
	params := &openapi.ListAuditsParams{}
	if opts.Actor != "" {
		params.Actor = &opts.Actor
	}
	if opts.MachineID != "" {
		params.MachineId = &opts.MachineID
	}
	if opts.Action != "" {
		action := openapi.ListAuditsParamsAction(opts.Action)
		params.Action = &action
	}
	if opts.PageSize != 0 {
		params.PageSize = &opts.PageSize
	}
	if opts.PageToken != "" {
		params.PageToken = &opts.PageToken
	}
	r, err := c.api.ListAuditsWithResponse(ctx, params)
	if err != nil {
		return nil, err
	}
	if r.JSON200 == nil {
		return nil, responseError(r.StatusCode(), r.JSON400, r.JSON401, r.JSON403, r.JSON503)
	}
	page := &AuditPage{Items: make([]AuditRecord, len(r.JSON200.Items)), NextPageToken: r.JSON200.NextPageToken}
	for i, item := range r.JSON200.Items {
		page.Items[i] = auditRecord(item)
	}
	return page, nil
}

// GetAudit retrieves one record by its audit UUID.
func (c *Client) GetAudit(ctx context.Context, auditID string) (*AuditRecord, error) {
	if !validPathID(auditID) {
		return nil, errors.New("invalid audit ID")
	}
	r, err := c.api.GetAuditWithResponse(ctx, auditID)
	if err != nil {
		return nil, err
	}
	if r.JSON200 == nil {
		return nil, responseError(r.StatusCode(), r.JSON400, r.JSON401, r.JSON403, r.JSON404, r.JSON503)
	}
	result := auditRecord(*r.JSON200)
	return &result, nil
}
