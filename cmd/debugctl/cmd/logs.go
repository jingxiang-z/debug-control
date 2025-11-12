package cmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	"github.com/google/uuid"
	apiv1 "github.com/jingxiang-z/debug-control/pkg/proto/api/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
	"github.com/spf13/cobra"
)

func newLogsCmd() *cobra.Command {
	var opts struct {
		machine     string
		filePath    string
		journalUnit string
		tailLines   int
		since       string
		follow      bool
		maxDuration time.Duration
		maxBytes    uint64
		requestID   string
	}

	cmd := &cobra.Command{
		Use:   "logs [file-path]",
		Short: "Stream or retrieve logs from a machine",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if opts.machine == "" {
				return errors.New("--machine is required")
			}
			filePath := opts.filePath
			if len(args) > 0 {
				filePath = args[0]
			}
			if filePath == "" && opts.journalUnit == "" {
				return errors.New("specify a file path argument or --journal-unit")
			}
			if filePath != "" && opts.journalUnit != "" {
				return errors.New("file path and --journal-unit are mutually exclusive")
			}

			requestID := opts.requestID
			if requestID == "" {
				requestID = uuid.New().String()
			}

			baseCtx := cmd.Context()
			if baseCtx == nil {
				baseCtx = context.Background()
			}
			ctx, cancel := context.WithCancel(baseCtx)
			defer cancel()

			client, conn, err := rootOpts.apiClient(ctx)
			if err != nil {
				return err
			}
			defer conn.Close()

			req := &apiv1.LogsReq{
				RequestId: requestID,
				MachineId: opts.machine,
				TailLines: uint32(maxInt(opts.tailLines, 0)),
				Follow:    opts.follow,
			}
			if opts.maxBytes > 0 {
				req.MaxBytes = opts.maxBytes
			}
			if opts.maxDuration > 0 {
				req.MaxDurationS = maxDurationSeconds(opts.maxDuration)
			}

			if opts.since != "" {
				sinceMs, err := parseSince(opts.since)
				if err != nil {
					return err
				}
				req.SinceUnixMs = sinceMs
			}

			if filePath != "" {
				req.Source = &apiv1.LogsReq_FilePath{FilePath: filePath}
			} else {
				req.Source = &apiv1.LogsReq_JournalUnit{JournalUnit: opts.journalUnit}
			}

			fmt.Fprintf(stderr, "Request %s → %s logs\n", requestID, opts.machine)

			stream, err := client.Logs(ctx, req)
			if err != nil {
				return err
			}

			registerCancelOnInterrupt(ctx, requestID, client, cancel)

			var trailer *commonv1.LogTrailer
		streamLoop:
			for {
				event, err := stream.Recv()
				if err != nil {
					if err == io.EOF {
						break
					}
					return err
				}
				switch evt := event.Kind.(type) {
				case *apiv1.LogEvent_Chunk:
					if data := evt.Chunk.GetData(); len(data) > 0 {
						stdout.Write(data)
					}
				case *apiv1.LogEvent_Trailer:
					trailer = evt.Trailer
					break streamLoop
				}
			}

			if trailer == nil {
				return errors.New("log stream ended without trailer")
			}

			fmt.Fprintf(stderr, "\nBytes: %d | Result: %s | Policy: %s\n",
				trailer.GetBytesSent(), trailer.GetEndedReason(), trailer.GetPolicyRev())
			return nil
		},
	}

	cmd.Flags().StringVar(&opts.machine, "machine", "", "Target machine ID")
	cmd.MarkFlagRequired("machine") //nolint:errcheck
	cmd.Flags().StringVar(&opts.filePath, "file", "", "Explicit log file path (overrides positional argument)")
	cmd.Flags().StringVar(&opts.journalUnit, "journal-unit", "", "Read from journald unit instead of a file path")
	cmd.Flags().IntVar(&opts.tailLines, "tail", 0, "Only return the most recent N lines (0 = server default)")
	cmd.Flags().StringVar(&opts.since, "since", "", "Only include entries after this RFC3339 timestamp or relative duration (e.g. 10m)")
	cmd.Flags().BoolVar(&opts.follow, "follow", false, "Stream logs until canceled")
	cmd.Flags().DurationVar(&opts.maxDuration, "max-duration", defaultLogsDuration(), "Stop streaming after this duration")
	cmd.Flags().Uint64Var(&opts.maxBytes, "max-bytes", defaultLogsMaxBytes(), "Stop streaming after sending this many bytes")
	cmd.Flags().StringVar(&opts.requestID, "request-id", "", "Optional request identifier for tracking/canceling")

	return cmd
}

func maxInt(v, min int) int {
	if v < min {
		return min
	}
	return v
}

func maxDurationSeconds(d time.Duration) uint32 {
	if d <= 0 {
		return 0
	}
	secs := d.Seconds()
	if secs > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(secs)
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
