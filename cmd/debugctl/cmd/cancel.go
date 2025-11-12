package cmd

import (
	"errors"
	"fmt"

	apiv1 "github.com/jingxiang-z/debug-control/pkg/proto/api/v1"
	"github.com/spf13/cobra"
)

func newCancelCmd() *cobra.Command {
	var requestID string

	cmd := &cobra.Command{
		Use:   "cancel <request-id>",
		Short: "Cancel an in-flight exec or log request",
		Args:  cobra.RangeArgs(0, 1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) > 0 {
				requestID = args[0]
			}
			if requestID == "" {
				return errors.New("request ID is required")
			}

			ctx, cancel := rootOpts.requestCtx(cmd.Context())
			defer cancel()

			client, conn, err := rootOpts.apiClient(ctx)
			if err != nil {
				return err
			}
			defer conn.Close()

			resp, err := client.Cancel(ctx, &apiv1.CancelReq{RequestId: requestID})
			if err != nil {
				return err
			}

			if rootOpts.useJSON() {
				return printJSON(resp)
			}

			if resp.GetAccepted() {
				fmt.Fprintf(stdout, "Cancel accepted: %s\n", resp.GetMessage())
			} else {
				fmt.Fprintf(stdout, "Cancel rejected: %s\n", resp.GetMessage())
			}
			return nil
		},
	}

	cmd.Flags().StringVar(&requestID, "request-id", "", "Request identifier to cancel (optional positional arg overrides)")

	return cmd
}
