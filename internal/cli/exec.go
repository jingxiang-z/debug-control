package cli

import (
	"context"
	"errors"
	"time"

	v1 "github.com/jingxiang-z/sreplane/pkg/client/v1"
	"github.com/spf13/cobra"
)

func durationSeconds(d time.Duration) int {
	if d == 0 {
		return 0
	}
	return int(1 + (d-1)/time.Second)
}

func (a *app) newExecCmd() *cobra.Command {
	var opts v1.ExecOptions
	var timeout time.Duration
	cmd := &cobra.Command{
		Use:     "exec <machine-id> -- <command> [args...]",
		Short:   "Execute a command on a machine",
		Example: "  srectl exec node-1 --timeout 10s -- uname -a",
		Args: func(cmd *cobra.Command, args []string) error {
			if len(args) < 2 || cmd.ArgsLenAtDash() != 1 {
				return errors.New("expected machine ID followed by -- and a command")
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			if timeout < 0 {
				return errors.New("--timeout must be nonnegative")
			}
			opts.Command = args[1]
			opts.Args = args[2:]
			opts.TimeoutSeconds = durationSeconds(timeout)
			client, err := a.restClient()
			if err != nil {
				return err
			}
			return a.consume(cmd.Context(), client, opts.OperationID, func(ctx context.Context, id string) (*v1.Stream, error) {
				opts.OperationID = id
				return client.Exec(ctx, args[0], opts)
			})
		},
	}
	f := cmd.Flags()
	f.DurationVar(&timeout, "timeout", v1.DefaultOperationSeconds*time.Second, "Command timeout")
	f.Int64Var(&opts.MaxOutputBytes, "max-output-bytes", v1.MaxOperationBytes, "Combined stdout and stderr byte limit")
	f.StringVar(&opts.OperationID, "operation-id", "", "Optional ID for cancellation")
	return cmd
}
