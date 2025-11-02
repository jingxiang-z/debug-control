package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/jingxiang-z/debug-control/internal/agent/client"
	"github.com/jingxiang-z/debug-control/internal/agent/machine"
)

var (
	controlPlaneAddr = flag.String("control-plane", "localhost:8443", "Control plane gRPC address")
	machineID        = flag.String("machine-id", "", "Machine ID (default: read from /etc/machine-id)")
	logLevel         = flag.String("log-level", "info", "Log level (debug, info, warn, error)")
	agentVersion     = "v0.1.0-dev"
)

func main() {
	flag.Parse()

	// Setup logger with log level
	var level slog.Level
	switch *logLevel {
	case "debug":
		level = slog.LevelDebug
	case "info":
		level = slog.LevelInfo
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	opts := &slog.HandlerOptions{
		Level: level,
	}
	logger := slog.New(slog.NewTextHandler(os.Stdout, opts))
	logger.Info("starting debugd agent", "version", agentVersion, "log_level", *logLevel)

	// Get machine ID
	mid := *machineID
	if mid == "" {
		var err error
		mid, err = machine.GetMachineID()
		if err != nil {
			logger.Error("failed to get machine ID", "err", err)
			os.Exit(1)
		}
	}

	logger.Info("machine identified", "machine_id", mid)

	// Create client
	cfg := client.Config{
		ControlPlaneAddr: *controlPlaneAddr,
		MachineID:        mid,
		Logger:           logger,
		AgentVersion:     agentVersion,
	}

	c, err := client.New(cfg)
	if err != nil {
		logger.Error("failed to create client", "err", err)
		os.Exit(1)
	}

	// Setup signal handling
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigCh
		logger.Info("shutdown signal received", "signal", sig.String())
		cancel()
	}()

	// Run agent
	logger.Info("starting agent connection", "control_plane", *controlPlaneAddr)
	if err := c.Run(ctx); err != nil && err != context.Canceled {
		logger.Error("agent failed", "err", err)
		os.Exit(1)
	}

	// Cleanup
	if err := c.Close(); err != nil {
		logger.Error("error during shutdown", "err", err)
	}

	logger.Info("agent stopped")
}
