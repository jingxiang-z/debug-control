// Package cli implements srectl.
package cli

import (
	"fmt"
	"io"

	"github.com/spf13/cobra"
)

type app struct {
	*options
	stdout   io.Writer
	stderr   io.Writer
	exitCode int
}

// Run executes a single invocation with independent flags and I/O.
func Run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	cli := &app{options: newOptions(), stdout: stdout, stderr: stderr}
	root := cli.rootCommand()
	root.SetArgs(append([]string{}, args...))
	root.SetIn(stdin)
	root.SetOut(stdout)
	root.SetErr(stderr)
	if err := root.Execute(); err != nil {
		fmt.Fprintf(stderr, "Error: %v\n", err)
		return 1
	}
	return cli.exitCode
}

func (a *app) rootCommand() *cobra.Command {
	root := &cobra.Command{
		Use:               "srectl",
		Short:             "SRE Plane command-line client",
		SilenceUsage:      true,
		SilenceErrors:     true,
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error { return a.validate() },
	}
	a.bindFlags(root)
	get := &cobra.Command{Use: "get", Short: "Retrieve resources"}
	get.AddCommand(a.getMachinesCmd(), a.getAuditsCmd())
	describe := &cobra.Command{Use: "describe", Short: "Show detailed resource information"}
	describe.AddCommand(a.describeMachineCmd(), a.describeAuditCmd())
	root.AddCommand(get, describe, a.newExecCmd(), a.newLogsCmd(), a.newCancelCmd())
	return root
}
