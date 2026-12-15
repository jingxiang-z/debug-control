package cli

import (
	"context"
	"fmt"
	"slices"
	"strings"

	v1 "github.com/jingxiang-z/sreplane/pkg/client/v1"
	"github.com/spf13/cobra"
)

func (a *app) getMachinesCmd() *cobra.Command {
	var opts v1.ListMachinesOptions
	cmd := &cobra.Command{
		Use:     "machines [machine-id]",
		Aliases: []string{"machine"},
		Short:   "List machines or get one by ID",
		Args:    cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) == 1 {
				for _, name := range []string{"query", "selector", "page-size", "page-token"} {
					if cmd.Flags().Changed(name) {
						return fmt.Errorf("--%s applies only to a machine list", name)
					}
				}
				return a.getMachine(cmd.Context(), args[0], false)
			}
			client, err := a.inventoryClient()
			if err != nil {
				return err
			}
			ctx, cancel := a.requestCtx(cmd.Context())
			defer cancel()
			page, err := client.ListMachines(ctx, opts)
			if err != nil {
				return err
			}
			if a.structured() {
				return a.printStructured(page)
			}
			if page.NextPageToken != "" {
				fmt.Fprintf(a.stderr, "Next page token: %s\n", page.NextPageToken)
			}
			return a.machineTable(page.Items)
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&opts.Query, "query", "", "Match machine IDs or label values on this page")
	flags.StringVarP(&opts.LabelSelector, "selector", "l", "", "Kubernetes label selector")
	flags.IntVar(&opts.PageSize, "page-size", 0, "Number of machines per page (server default 50)")
	flags.StringVar(&opts.PageToken, "page-token", "", "Continue from a previous page")
	return cmd
}

func (a *app) describeMachineCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "machine <machine-id>",
		Aliases: []string{"machines"},
		Short:   "Show machine details and labels",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return a.getMachine(cmd.Context(), args[0], true)
		},
	}
}

func (a *app) getMachine(parent context.Context, id string, describe bool) error {
	client, err := a.inventoryClient()
	if err != nil {
		return err
	}
	ctx, cancel := a.requestCtx(parent)
	defer cancel()
	m, err := client.GetMachine(ctx, id)
	if err != nil {
		return err
	}
	if a.structured() {
		return a.printStructured(m)
	}
	if !describe {
		return a.machineTable([]v1.Machine{*m})
	}
	labels := make([]string, 0, len(m.Labels))
	for k, v := range m.Labels {
		labels = append(labels, k+"="+v)
	}
	slices.Sort(labels)
	_, err = fmt.Fprintf(a.stdout, "ID: %s\nStatus: %s\nUptime: %s\nLast Seen: %s\nAgent Version: %s\nLabels: %s\n", m.ID, m.Status, humanizeUptime(uint64(m.UptimeSeconds)), timeAgoDetailed(m.LastSeen), m.AgentVersion, strings.Join(labels, ", "))
	return err
}

func (a *app) machineTable(items []v1.Machine) error {
	rows := make([][]string, 0, len(items))
	for _, m := range items {
		rows = append(rows, []string{m.ID, m.Status, humanizeUptime(uint64(m.UptimeSeconds)), timeAgo(m.LastSeen)})
	}
	return a.renderTable([]string{"ID", "STATUS", "UPTIME", "LAST SEEN"}, rows)
}
