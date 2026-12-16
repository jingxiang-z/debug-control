package cli

import (
	"fmt"

	"github.com/spf13/cobra"
)

func (a *app) newCancelCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "cancel <operation-id>",
		Short:   "Forward cancellation of a command or log stream",
		Example: "  srectl cancel op-123",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, err := a.restClient()
			if err != nil {
				return err
			}
			result, err := a.cancel(client, args[0])
			if err != nil {
				return err
			}
			if a.structured() {
				return a.printStructured(result)
			}
			_, err = fmt.Fprintf(a.stdout, "Cancellation forwarded for %s\n", result.ID)
			return err
		},
	}
}
