package cli

import (
	"context"
	"fmt"
	"time"

	v1 "github.com/jingxiang-z/sreplane/pkg/client/v1"
	"github.com/spf13/cobra"
)

func (a *app) getAuditsCmd() *cobra.Command {
	var opts v1.ListAuditsOptions
	cmd := &cobra.Command{
		Use:     "audits [audit-id]",
		Aliases: []string{"audit"},
		Short:   "List audit records or get one by UUID",
		Args:    cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) == 1 {
				for _, name := range []string{"actor", "machine-id", "action", "page-size", "page-token"} {
					if cmd.Flags().Changed(name) {
						return fmt.Errorf("--%s applies only to an audit list", name)
					}
				}
				return a.getAudit(cmd.Context(), args[0], false)
			}
			client, err := a.restClient()
			if err != nil {
				return err
			}
			ctx, cancel := a.requestCtx(cmd.Context())
			defer cancel()
			page, err := client.ListAudits(ctx, opts)
			if err != nil {
				return err
			}
			if a.structured() {
				return a.printStructured(page)
			}
			if page.NextPageToken != "" {
				fmt.Fprintf(a.stderr, "Next page token: %s\n", page.NextPageToken)
			}
			return a.auditTable(page.Items)
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&opts.Actor, "actor", "", "Filter by actor username")
	flags.StringVar(&opts.MachineID, "machine-id", "", "Filter by full machine ID")
	flags.StringVar(&opts.Action, "action", "", "Filter by action (exec|logs)")
	flags.IntVar(&opts.PageSize, "page-size", 0, "Number of records per page (server default 50)")
	flags.StringVar(&opts.PageToken, "page-token", "", "Continue from a previous page")
	return cmd
}

func (a *app) describeAuditCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "audit <audit-id>",
		Aliases: []string{"audits"},
		Short:   "Show audit record details",
		Args:    cobra.ExactArgs(1),
		RunE:    func(cmd *cobra.Command, args []string) error { return a.getAudit(cmd.Context(), args[0], true) },
	}
}

func (a *app) getAudit(parent context.Context, id string, describe bool) error {
	client, err := a.restClient()
	if err != nil {
		return err
	}
	ctx, cancel := a.requestCtx(parent)
	defer cancel()
	r, err := client.GetAudit(ctx, id)
	if err != nil {
		return err
	}
	if a.structured() {
		return a.printStructured(r)
	}
	if !describe {
		return a.auditTable([]v1.AuditRecord{*r})
	}
	rows := [][]string{
		{"Operation ID:", r.OperationID}, {"Machine ID:", r.MachineID},
		{"Actor:", r.Actor}, {"Action:", r.Action}, {"Result:", r.Result},
		{"Bytes transferred:", fmt.Sprint(r.BytesTransferred)},
		{"Start:", r.StartTime.UTC().Format(time.RFC3339Nano)},
		{"End:", r.EndTime.UTC().Format(time.RFC3339Nano)},
		{"Recorded:", r.RecordedAt.UTC().Format(time.RFC3339Nano)},
	}
	if r.Command != "" {
		rows = append(rows, []string{"Command:", fmt.Sprintf("%q", r.Command)}, []string{"Args:", fmt.Sprintf("%q", r.Args)})
	}
	if r.Source != "" {
		rows = append(rows, []string{"Source:", fmt.Sprintf("%q", r.Source)})
	}
	if r.ExitCode != nil {
		rows = append(rows, []string{"Exit code:", fmt.Sprint(*r.ExitCode)})
	}
	if r.OriginalActor != "" {
		rows = append(rows, []string{"Original actor:", r.OriginalActor})
	}
	if r.CancellationActor != "" {
		rows = append(rows, []string{"Cancellation actor:", r.CancellationActor})
	}
	if r.TimeToKillMs != nil {
		rows = append(rows, []string{"Time to kill:", fmt.Sprintf("%dms", *r.TimeToKillMs)})
	}
	return a.renderTable([]string{"ID:", r.ID}, rows)
}

func (a *app) auditTable(items []v1.AuditRecord) error {
	rows := make([][]string, 0, len(items))
	for _, r := range items {
		rows = append(rows, []string{r.ID, r.Actor, r.MachineID, r.Action, r.Result, r.StartTime.UTC().Format(time.RFC3339), r.EndTime.UTC().Format(time.RFC3339)})
	}
	return a.renderTable([]string{"ID", "ACTOR", "MACHINE", "ACTION", "RESULT", "START", "END"}, rows)
}
