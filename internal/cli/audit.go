package cli

import (
	"fmt"

	apiv1 "github.com/jingxiang-z/sreplane/pkg/proto/api/v1"
	"github.com/spf13/cobra"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (a *app) newAuditCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "audit",
		Short: "Query audit records",
	}
	cmd.AddCommand(a.newAuditListCmd())
	return cmd
}

func (a *app) newAuditListCmd() *cobra.Command {
	var opts struct {
		pageSize  int
		pageToken string
		actor     string
		machine   string
		action    string
	}

	cmd := &cobra.Command{
		Use:   "list",
		Short: "List audit records",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := a.requestCtx(cmd.Context())
			defer cancel()

			client, conn, err := a.grpcClient(ctx)
			if err != nil {
				return err
			}
			defer conn.Close()

			req := &apiv1.ListAuditsReq{
				PageSize:  uint32(opts.pageSize),
				PageToken: opts.pageToken,
				Actor:     opts.actor,
				MachineId: opts.machine,
				Action:    opts.action,
			}

			resp, err := client.ListAudits(ctx, req)
			if err != nil {
				if status.Code(err) == codes.Unimplemented {
					return fmt.Errorf("audit API not available on this control plane yet")
				}
				return err
			}

			if a.useJSON() {
				return a.printJSON(resp)
			}

			rows := make([][]string, 0, len(resp.Audits))
			for _, record := range resp.Audits {
				rows = append(rows, []string{
					record.GetId(),
					record.GetActor(),
					record.GetMachineId(),
					record.GetAction(),
					record.GetResult(),
					formatTimestampShort(record.GetStartTs()),
					formatTimestampShort(record.GetEndTs()),
				})
			}

			a.renderTable([]string{"ID", "ACTOR", "MACHINE", "ACTION", "RESULT", "START", "END"}, rows)

			if resp.NextPageToken != "" {
				fmt.Fprintf(a.stderr, "Next page token: %s\n", resp.NextPageToken)
			}
			return nil
		},
	}

	cmd.Flags().IntVar(&opts.pageSize, "page-size", 0, "Number of records per page")
	cmd.Flags().StringVar(&opts.pageToken, "page-token", "", "Continue listing from this token")
	cmd.Flags().StringVar(&opts.actor, "actor", "", "Filter by actor username")
	cmd.Flags().StringVar(&opts.machine, "machine", "", "Filter by machine")
	cmd.Flags().StringVar(&opts.action, "action", "", "Filter by action (exec|logs)")

	return cmd
}
