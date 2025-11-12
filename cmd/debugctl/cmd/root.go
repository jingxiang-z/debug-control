package cmd

import (
	"fmt"

	"github.com/spf13/cobra"
)

var (
	rootOpts = newOptions()
	rootCmd  = newRootCommand()
)

func newRootCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:           "debugctl",
		Short:         "Debug Control CLI for interacting with the control plane",
		SilenceUsage:  true,
		SilenceErrors: true,
	}

	rootOpts.bindFlags(cmd)

	cmd.AddCommand(
		newMachinesCmd(),
		newExecCmd(),
		newLogsCmd(),
		newCancelCmd(),
		newAuditCmd(),
	)

	return cmd
}

// Execute runs the CLI.
func Execute() error {
	if err := rootOpts.validate(); err != nil {
		return err
	}
	return rootCmd.Execute()
}

// PrintError writes an error to stderr with friendly formatting.
func PrintError(err error) {
	if err == nil {
		return
	}
	fmt.Fprintf(stderr, "Error: %v\n", err)
}
