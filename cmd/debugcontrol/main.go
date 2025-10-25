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
	agentv1 "github.com/jingxiang-z/debug-control/pkg/proto/agent/v1"
	"google.golang.org/grpc"
)

func main() {
	var (
		listenAddr = flag.String("listen", ":8443", "gRPC listen address for agent connections")
	)

	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{}))
	logger.Info("starting debug-control backend", "listen_addr", *listenAddr)

	grpcServer := grpc.NewServer()
	controlServer := agentserver.New(agentserver.Config{
		Logger: logger,
	})

	agentv1.RegisterDebugControlServiceServer(grpcServer, controlServer)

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
