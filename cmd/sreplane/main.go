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

	"github.com/jingxiang-z/sreplane/internal/auth"
	"github.com/jingxiang-z/sreplane/internal/controlplane/agentserver"
	"github.com/jingxiang-z/sreplane/internal/controlplane/apiserver"
	"github.com/jingxiang-z/sreplane/internal/controlplane/auditlog"
	"github.com/jingxiang-z/sreplane/internal/controlplane/dispatcher"
	"github.com/jingxiang-z/sreplane/internal/controlplane/k8sclient"
	"github.com/jingxiang-z/sreplane/internal/controlplane/policy"
	agentv1 "github.com/jingxiang-z/sreplane/pkg/proto/agent/v1"
	apiv1 "github.com/jingxiang-z/sreplane/pkg/proto/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func main() {
	var (
		listenAddr    = flag.String("listen", ":8443", "gRPC listen address for agent connections")
		kubeconfig    = flag.String("kubeconfig", "", "Path to kubeconfig file (defaults to in-cluster config or ~/.kube/config)")
		defaultPolicy = flag.String("default-policy", "default-policy", "Name of the default Policy CR to use when a machine omits spec.policyRef")
		auditDSN      = flag.String("audit-dsn", "postgres://postgres@localhost:5432/sreplane?sslmode=disable", "PostgreSQL DSN for audit log storage (empty to disable)")
	)

	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{}))
	logger.Info("starting sreplane", "listen_addr", *listenAddr)

	// Initialize Kubernetes client
	k8sClient, err := k8sclient.New(k8sclient.Config{
		Kubeconfig: *kubeconfig,
		Logger:     logger,
	})
	if err != nil {
		logger.Error("failed to initialize kubernetes client", "error", err)
		os.Exit(1)
	}
	machineClient := k8sClient.Machines()
	policyClient := k8sClient.Policies()

	policyEval, err := policy.New(policy.Config{
		MachineClient:     machineClient,
		PolicyClient:      policyClient,
		DefaultPolicyName: *defaultPolicy,
		Logger:            logger,
	})
	if err != nil {
		logger.Error("failed to initialize policy evaluator", "error", err)
		os.Exit(1)
	}

	var auditStore *auditlog.Store
	if *auditDSN != "" {
		storeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		auditStore, err = auditlog.NewPostgresStore(storeCtx, auditlog.Config{
			DSN:             *auditDSN,
			MaxOpenConns:    10,
			MaxIdleConns:    5,
			ConnMaxLifetime: 5 * time.Minute,
		})
		if err != nil {
			logger.Error("failed to initialize audit store", "error", err)
			os.Exit(1)
		}
		defer auditStore.Close()
	} else {
		logger.Warn("audit storage disabled (no audit DSN provided)")
	}

	kubeClientset := k8sClient.Kubernetes()
	if kubeClientset == nil {
		logger.Error("kubernetes typed client not available")
		os.Exit(1)
	}

	tokenAuthenticator, err := auth.NewTokenReviewAuthenticator(auth.TokenReviewConfig{
		Client: kubeClientset.AuthenticationV1().TokenReviews(),
		Logger: logger,
	})
	if err != nil {
		logger.Error("failed to initialize token authenticator", "error", err)
		os.Exit(1)
	}

	var serverOpts []grpc.ServerOption
	if tokenAuthenticator != nil {
		serverOpts = append(serverOpts,
			grpc.UnaryInterceptor(auth.UnaryServerInterceptor(tokenAuthenticator)),
			grpc.StreamInterceptor(auth.StreamServerInterceptor(tokenAuthenticator)),
		)
	}

	grpcServer := grpc.NewServer(serverOpts...)
	agentServer := agentserver.New(agentserver.Config{
		Logger:        logger,
		MachineClient: machineClient,
	})

	dispatchCfg := dispatcher.Config{
		AgentSender:    agentServer,
		PolicyResolver: policyEval,
		Logger:         logger,
	}
	// Keep the interface nil when auditing is disabled.
	if auditStore != nil {
		dispatchCfg.AuditSink = auditStore
	}
	dispatch := dispatcher.New(dispatchCfg)
	agentServer.SetMessageHandler(dispatch)

	apiServer := apiserver.New(apiserver.Config{
		Logger:         logger,
		Dispatcher:     dispatch,
		MachineClient:  machineClient,
		AuditStore:     auditStore,
		ExecAuthorizer: policyEval,
		LogsAuthorizer: policyEval,
	})

	agentv1.RegisterAgentServiceServer(grpcServer, agentServer)
	apiv1.RegisterOperatorServiceServer(grpcServer, apiServer)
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
		agentServer.Shutdown() // Shutdown agent server to flush pending status updates
		close(done)
	}()

	select {
	case <-done:
		logger.Info("gRPC server stopped")
	case <-shutdownCtx.Done():
		logger.Warn("force stopping gRPC server")
		grpcServer.Stop()
		<-done
		logger.Info("gRPC server stopped")
	}

	logger.Info("shutdown complete")
}
