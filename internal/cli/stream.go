package cli

import (
	"context"
	"fmt"
	"os"
	"os/signal"

	v1 "github.com/jingxiang-z/sreplane/pkg/client/v1"
)

func (a *app) cancel(client *v1.Client, id string) (*v1.Cancellation, error) {
	ctx, cancel := a.requestCtx(context.Background())
	defer cancel()
	return client.Cancel(ctx, id)
}

func (a *app) consume(client *v1.Client, stream *v1.Stream) error {
	defer stream.Close()
	interrupts := make(chan os.Signal, 1)
	signal.Notify(interrupts, os.Interrupt)
	defer signal.Stop(interrupts)
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	fmt.Fprintf(a.stderr, "Operation ID: %s\n", first.OperationID)
	stop := make(chan struct{})
	finished := make(chan struct{})
	var interrupted bool
	var cancelErr error
	go func() {
		defer close(finished)
		select {
		case <-stop:
		case <-interrupts:
			interrupted = true
			_, cancelErr = a.cancel(client, first.OperationID)
			stream.Close()
		}
	}()
	err = a.copyOutput(stream)
	close(stop)
	<-finished
	if interrupted {
		if cancelErr != nil {
			return fmt.Errorf("cancel operation: %w", cancelErr)
		}
		a.exitCode = 130
		return nil
	}
	return err
}

func (a *app) copyOutput(stream *v1.Stream) error {
	for {
		event, err := stream.Recv()
		if err != nil {
			return err
		}
		if result := event.Completed; result != nil {
			if result.ExitCode != nil && *result.ExitCode > 0 {
				a.exitCode = *result.ExitCode
				return nil
			}
			switch result.Reason {
			case "exited", "eof":
				return nil
			case "limit_exceeded":
				fmt.Fprintln(a.stderr, "Output limit reached")
				return nil
			default:
				return fmt.Errorf("operation ended with reason %s", result.Reason)
			}
		}
		dst := a.stdout
		if event.Stream == "stderr" {
			dst = a.stderr
		}
		if _, err := dst.Write(event.Data); err != nil {
			return err
		}
	}
}
