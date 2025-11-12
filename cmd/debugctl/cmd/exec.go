package cmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"time"

	"github.com/google/uuid"
	apiv1 "github.com/jingxiang-z/debug-control/pkg/proto/api/v1"
	commonv1 "github.com/jingxiang-z/debug-control/pkg/proto/common/v1"
	"github.com/spf13/cobra"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newExecCmd() *cobra.Command {
	var opts struct {
		machine   string
		timeout   time.Duration
		maxBytes  uint64
		requestID string
	}

	cmd := &cobra.Command{
		Use:   "exec --machine <id> -- <command> [args]",
		Short: "Execute an allow-listed diagnostic command on a machine",
		Args: func(cmd *cobra.Command, args []string) error {
			if len(args) == 0 {
				return errors.New("command to execute is required (provide after --)")
			}
			return nil
		},
		DisableFlagsInUseLine: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			if opts.machine == "" {
				return errors.New("--machine is required")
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

			req := &apiv1.ExecCommandReq{
				RequestId: requestID,
				MachineId: opts.machine,
				Command:   args[0],
				Args:      args[1:],
			}
			if opts.timeout > 0 {
				req.TimeoutSec = uint32(opts.timeout.Seconds())
			}
			if opts.maxBytes > 0 {
				req.MaxOutputBytes = opts.maxBytes
			}

			fmt.Fprintf(stderr, "Request %s → %s: %s %v\n", requestID, opts.machine, req.Command, req.Args)

			stream, err := client.Exec(ctx, req)
			if err != nil {
				return err
			}

			registerCancelOnInterrupt(ctx, requestID, client, cancel)

			var trailer *commonv1.ExecTrailer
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
				case *apiv1.ExecEvent_Chunk:
					writeExecChunk(evt.Chunk)
				case *apiv1.ExecEvent_Trailer:
					trailer = evt.Trailer
					break streamLoop
				default:
					// no-op
				}
			}

			if trailer == nil {
				return errors.New("stream ended without trailer")
			}

			fmt.Fprintf(stderr, "\nExit code: %d | Result: %s | Stdout bytes: %d | Stderr bytes: %d\n",
				trailer.GetExitCode(), trailer.GetNote(), trailer.GetBytesStdout(), trailer.GetBytesStderr())
			return nil
		},
	}

	cmd.Flags().StringVar(&opts.machine, "machine", "", "Target machine ID")
	cmd.Flags().DurationVar(&opts.timeout, "timeout", defaultExecTimeout(), "Command timeout (e.g. 30s)")
	cmd.Flags().Uint64Var(&opts.maxBytes, "max-output-bytes", defaultExecMaxOutput(), "Soft cap on combined stdout/stderr bytes")
	cmd.Flags().StringVar(&opts.requestID, "request-id", "", "Optional request identifier for tracking/canceling")
	cmd.MarkFlagRequired("machine") //nolint:errcheck
	cmd.Flags().SetInterspersed(false)
	return cmd
}

func writeExecChunk(chunk *commonv1.ExecChunk) {
	if chunk == nil {
		return
	}
	var dest io.Writer = stdout
	if chunk.GetStream() == commonv1.ExecStream_STDERR {
		dest = stderr
	}
	if len(chunk.GetData()) > 0 {
		dest.Write(chunk.GetData())
	}
}

func registerCancelOnInterrupt(ctx context.Context, requestID string, client apiv1.DebugAPIServiceClient, cancel context.CancelFunc) {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt)
	go func() {
		defer signal.Stop(sigCh)
		select {
		case <-ctx.Done():
			return
		case <-sigCh:
			fmt.Fprintf(stderr, "\nInterrupt received, attempting to cancel %s ...\n", requestID)
			cancelCtx, cancelFn := rootOpts.requestCtx(context.Background())
			defer cancelFn()
			_, err := client.Cancel(cancelCtx, &apiv1.CancelReq{RequestId: requestID})
			if err != nil {
				if status.Code(err) != codes.Canceled {
					fmt.Fprintf(stderr, "Cancel request failed: %v\n", err)
				}
			} else {
				fmt.Fprintf(stderr, "Cancel acknowledged for %s\n", requestID)
			}
			cancel()
		}
	}()
}
