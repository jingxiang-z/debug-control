package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jingxiang-z/debug-control/internal/controlplane/agentserver"
	"github.com/jingxiang-z/debug-control/internal/controlplane/apiserver"
	"github.com/jingxiang-z/debug-control/internal/controlplane/dispatcher"
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	apiv1 "github.com/jingxiang-z/debug-control/pkg/proto/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func main() {
	var (
		listenAddr = flag.String("listen", ":8443", "gRPC listen address for agent connections")
	)

	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{}))
	logger.Info("starting debug-control backend", "listen_addr", *listenAddr)

	grpcServer := grpc.NewServer()
	agentServer := agentserver.New(agentserver.Config{
		Logger: logger,
	})

	dispatch := dispatcher.New(agentServer, logger)
	agentServer.SetMessageHandler(dispatch)

	apiServer := apiserver.New(apiserver.Config{
		Logger:     logger,
		Dispatcher: dispatch,
	})

	agentv1.RegisterDebugControlServiceServer(grpcServer, agentServer)
	apiv1.RegisterDebugAPIServiceServer(grpcServer, apiServer)
	reflection.Register(grpcServer)

	listener, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		logger.Error("failed to listen", "addr", *listenAddr, "err", err)
		os.Exit(1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		logger.Info("gRPC server serving", "addr", listener.Addr().String())
		if err := grpcServer.Serve(listener); err != nil {
			logger.Error("gRPC server exited", "err", err)
			cancel()
		}
	}()

	// Wait for shutdown signal.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		logger.Info("shutdown signal received", "signal", sig.String())
	case <-ctx.Done():
		logger.Info("context cancelled, shutting down")
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	done := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
		logger.Info("gRPC server stopped")
	case <-shutdownCtx.Done():
		logger.Warn("force stopping gRPC server")
		grpcServer.Stop()
	}
}
