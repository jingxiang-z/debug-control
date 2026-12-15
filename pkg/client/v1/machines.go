package v1

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jingxiang-z/sreplane/internal/openapi/v1"
)

// Machine is a stored inventory entry, including the most recent heartbeat.
type Machine struct {
	ID            string            `json:"id"`
	Labels        map[string]string `json:"labels"`
	Status        string            `json:"status"`
	UptimeSeconds int               `json:"uptimeSeconds"`
	AgentVersion  string            `json:"agentVersion"`
	LastSeen      *time.Time        `json:"lastSeen,omitempty"`
}

// ListMachinesOptions selects a page. Zero PageSize uses the server default.
type ListMachinesOptions struct {
	Query         string
	LabelSelector string
	PageSize      int
	PageToken     string
}

// MachinePage can have a continuation token even if no items matched Query.
type MachinePage struct {
	Items         []Machine `json:"items"`
	NextPageToken string    `json:"nextPageToken"`
}

func machine(m openapi.Machine) Machine {
	return Machine{
		ID: m.Id, Labels: m.Labels, Status: m.Status, UptimeSeconds: m.UptimeSeconds,
		AgentVersion: m.AgentVersion, LastSeen: m.LastSeen,
	}
}

// ListMachines retrieves one page of inventory.
func (c *Client) ListMachines(ctx context.Context, opts ListMachinesOptions) (*MachinePage, error) {
	if opts.PageSize < 0 {
		return nil, errors.New("page size cannot be negative")
	}
	params := &openapi.ListMachinesParams{}
	if opts.Query != "" {
		params.Q = &opts.Query
	}
	if opts.LabelSelector != "" {
		params.LabelSelector = &opts.LabelSelector
	}
	if opts.PageSize != 0 {
		params.PageSize = &opts.PageSize
	}
	if opts.PageToken != "" {
		params.PageToken = &opts.PageToken
	}
	r, err := c.api.ListMachinesWithResponse(ctx, params)
	if err != nil {
		return nil, err
	}
	if r.JSON200 == nil {
		return nil, responseError(r.StatusCode(), r.JSON400, r.JSON401, r.JSON403, r.JSON503)
	}
	page := &MachinePage{Items: make([]Machine, len(r.JSON200.Items)), NextPageToken: r.JSON200.NextPageToken}
	for i, item := range r.JSON200.Items {
		page.Items[i] = machine(item)
	}
	return page, nil
}

// GetMachine retrieves one machine by its full inventory ID.
func (c *Client) GetMachine(ctx context.Context, machineID string) (*Machine, error) {
	if strings.TrimSpace(machineID) == "" || strings.ContainsAny(machineID, "/\\") || machineID == "." || machineID == ".." {
		return nil, errors.New("invalid machine ID")
	}
	r, err := c.api.GetMachineWithResponse(ctx, machineID)
	if err != nil {
		return nil, err
	}
	if r.JSON200 == nil {
		return nil, responseError(r.StatusCode(), r.JSON400, r.JSON401, r.JSON403, r.JSON404, r.JSON503)
	}
	result := machine(*r.JSON200)
	return &result, nil
}
