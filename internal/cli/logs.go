package cli

import (
	"context"
	"errors"
	"fmt"
	"time"

	v1 "github.com/jingxiang-z/sreplane/pkg/client/v1"
	"github.com/spf13/cobra"
)

func (a *app) newLogsCmd() *cobra.Command {
	var opts v1.LogOptions
	var duration time.Duration
	var since string
	cmd := &cobra.Command{
		Use:     "logs <machine-id>",
		Short:   "Read a file or journal unit on a machine",
		Example: "  srectl logs node-1 --unit kubelet --tail 100 -f\n  srectl logs node-1 --file /var/log/app.log",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if (opts.FilePath == "") == (opts.JournalUnit == "") {
				return errors.New("specify exactly one of --file and --unit")
			}
			if opts.FilePath != "" && cmd.Flags().Changed("since") {
				return errors.New("--since requires --unit")
			}
			if since != "" {
				ms, err := parseSince(since)
				if err != nil {
					return err
				}
				opts.Since = time.UnixMilli(ms).UTC()
			}
			if duration < 0 {
				return errors.New("--max-duration must be nonnegative")
			}
			opts.MaxDurationSeconds = durationSeconds(duration)
			client, err := a.restClient()
			if err != nil {
				return err
			}
			return a.consume(cmd.Context(), client, opts.OperationID, func(ctx context.Context, id string) (*v1.Stream, error) {
				opts.OperationID = id
				return client.Logs(ctx, args[0], opts)
			})
		},
	}
	f := cmd.Flags()
	f.StringVar(&opts.FilePath, "file", "", "Read a log file")
	f.StringVar(&opts.JournalUnit, "unit", "", "Read a journal unit")
	f.IntVar(&opts.Tail, "tail", 0, "Number of recent lines")
	f.StringVar(&since, "since", "", "Journal only, RFC3339 timestamp or duration such as 10m")
	f.BoolVarP(&opts.Follow, "follow", "f", false, "Follow new entries")
	f.DurationVar(&duration, "max-duration", v1.DefaultOperationSeconds*time.Second, "Maximum stream duration")
	f.IntVar(&opts.MaxBytes, "max-bytes", v1.MaxOperationBytes, "Maximum log bytes")
	f.StringVar(&opts.OperationID, "operation-id", "", "Optional ID for cancellation")
	return cmd
}

func parseSince(input string) (int64, error) {
	if input == "" {
		return 0, nil
	}
	if t, err := time.Parse(time.RFC3339, input); err == nil {
		return t.UnixMilli(), nil
	}
	d, err := time.ParseDuration(input)
	if err != nil {
		return 0, fmt.Errorf("invalid --since value %q; use RFC3339 or duration like 10m", input)
	}
	if d <= 0 {
		return 0, errors.New("--since duration must be positive")
	}
	return time.Now().Add(-d).UnixMilli(), nil
}
