package cmd

import (
	"fmt"

	apiv1 "github.com/jingxiang-z/debug-control/pkg/proto/api/v1"
	"github.com/spf13/cobra"
)

func newMachinesCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "machines",
		Short: "Inspect registered machines",
	}

	cmd.AddCommand(
		newMachinesListCmd(),
		newMachinesGetCmd(),
	)

	return cmd
}

func newMachinesListCmd() *cobra.Command {
	var opts struct {
		query       string
		labels      string
		pageSize    int
		pageToken   string
		showDetails bool
	}

	cmd := &cobra.Command{
		Use:   "list",
		Short: "List machines visible to the current user",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := rootOpts.requestCtx(cmd.Context())
			defer cancel()

			client, conn, err := rootOpts.apiClient(ctx)
			if err != nil {
				return err
			}
			defer conn.Close()

			req := &apiv1.ListMachinesReq{
				Q:             opts.query,
				LabelSelector: opts.labels,
				PageSize:      uint32(opts.pageSize),
				PageToken:     opts.pageToken,
			}

			resp, err := client.ListMachines(ctx, req)
			if err != nil {
				return err
			}

			if rootOpts.useJSON() {
				return printJSON(resp)
			}

			rows := make([][]string, 0, len(resp.Machines))
			for _, m := range resp.Machines {
				rows = append(rows, []string{
					m.GetName(),
					m.GetStatus(),
					humanizeUptime(m.GetUptimeS()),
					timeAgo(m.GetLastSeen()),
					m.GetPolicyRev(),
				})
			}

			renderTable([]string{"NAME", "STATUS", "UPTIME", "LAST SEEN", "POLICY"}, rows)

			if resp.NextPageToken != "" {
				fmt.Fprintf(stderr, "Next page token: %s\n", resp.NextPageToken)
			}
			return nil
		},
	}

	cmd.Flags().StringVar(&opts.query, "query", "", "Free-text query (matches name, labels)")
	cmd.Flags().StringVar(&opts.labels, "selector", "", "Label selector filter (env=prod,region=us-west)")
	cmd.Flags().IntVar(&opts.pageSize, "page-size", 0, "Number of machines per page")
	cmd.Flags().StringVar(&opts.pageToken, "page-token", "", "Continue listing from this token")

	return cmd
}

func newMachinesGetCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "get <machine>",
		Short: "Show detailed information about a machine",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := args[0]
			ctx, cancel := rootOpts.requestCtx(cmd.Context())
			defer cancel()

			client, conn, err := rootOpts.apiClient(ctx)
			if err != nil {
				return err
			}
			defer conn.Close()

			resp, err := client.GetMachine(ctx, &apiv1.GetMachineReq{Name: name})
			if err != nil {
				return err
			}

			if rootOpts.useJSON() {
				return printJSON(resp)
			}

			fmt.Fprintf(stdout, "Name: %s\n", resp.GetName())
			fmt.Fprintf(stdout, "Status: %s\n", resp.GetStatus())
			fmt.Fprintf(stdout, "Uptime: %s\n", humanizeUptime(resp.GetUptimeS()))
			fmt.Fprintf(stdout, "Last Seen: %s\n", timeAgoDetailed(resp.GetLastSeen()))
			fmt.Fprintf(stdout, "Policy Revision: %s\n", resp.GetPolicyRev())
			fmt.Fprintf(stdout, "Agent Version: %s\n", resp.GetAgentVersion())
			if len(resp.GetLabels()) > 0 {
				fmt.Fprintf(stdout, "Labels:\n")
				for k, v := range resp.GetLabels() {
					fmt.Fprintf(stdout, "  %s=%s\n", k, v)
				}
			}
			return nil
		},
	}
	return cmd
}
