package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jingxiang-z/sreplane/internal/auth"
	"github.com/jingxiang-z/sreplane/internal/controlplane/agentserver"
	"github.com/jingxiang-z/sreplane/internal/controlplane/apiserver"
	"github.com/jingxiang-z/sreplane/internal/controlplane/auditlog"
	"github.com/jingxiang-z/sreplane/internal/controlplane/dispatcher"
	"github.com/jingxiang-z/sreplane/internal/controlplane/httpapi"
	"github.com/jingxiang-z/sreplane/internal/controlplane/k8sclient"
	agentv1 "github.com/jingxiang-z/sreplane/pkg/proto/agent/v1"
	apiv1 "github.com/jingxiang-z/sreplane/pkg/proto/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func main() {
	var (
		listenAddr = flag.String("listen", ":8443", "gRPC listen address for agents and operators")
		httpAddr   = flag.String("http-listen", "127.0.0.1:8080", "HTTP listen address for the REST API")
		kubeconfig = flag.String("kubeconfig", "", "Path to kubeconfig file (defaults to in-cluster config or ~/.kube/config)")
		auditDSN   = flag.String("audit-dsn", "postgres://postgres@localhost:5432/sreplane?sslmode=disable", "PostgreSQL DSN for audit log storage (empty to disable)")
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
		AgentSender: agentServer,
		Logger:      logger,
	}
	// Keep the interface nil when auditing is disabled.
	if auditStore != nil {
		dispatchCfg.AuditSink = auditStore
	}
	dispatch := dispatcher.New(dispatchCfg)
	agentServer.SetMessageHandler(dispatch)

	reviewer := kubeClientset.AuthorizationV1().SubjectAccessReviews()
	apiServer := apiserver.New(apiserver.Config{
		Logger:        logger,
		Dispatcher:    dispatch,
		MachineClient: machineClient,
		AuditStore:    auditStore,
		Reviewer:      reviewer,
	})

	agentv1.RegisterAgentServiceServer(grpcServer, agentServer)
	apiv1.RegisterOperatorServiceServer(grpcServer, apiServer)
	reflection.Register(grpcServer)

	listener, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		logger.Error("failed to listen", "addr", *listenAddr, "err", err)
		os.Exit(1)
	}

	httpListener, err := net.Listen("tcp", *httpAddr)
	if err != nil {
		listener.Close()
		logger.Error("failed to listen for HTTP", "addr", *httpAddr, "err", err)
		os.Exit(1)
	}
	gin.SetMode(gin.ReleaseMode)
	httpCfg := httpapi.Config{Dispatcher: dispatch, MachineClient: machineClient, Authenticator: tokenAuthenticator, Reviewer: reviewer}
	if auditStore != nil {
		httpCfg.AuditStore = auditStore
	}
	httpServer := &http.Server{
		Handler:           httpapi.New(httpCfg),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	logger.Info("serving", "grpc", listener.Addr(), "http", httpListener.Addr())
	serveErr := make(chan error, 2)
	go func() { serveErr <- grpcServer.Serve(listener) }()
	go func() { serveErr <- httpServer.Serve(httpListener) }()

	select {
	case err = <-serveErr:
		logger.Error("listener stopped unexpectedly", "err", err)
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	}
	stop()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(done)
	}()
	if shutdownErr := httpServer.Shutdown(shutdownCtx); shutdownErr != nil {
		logger.Warn("force stopping HTTP server", "err", shutdownErr)
		httpServer.Close()
	}
	select {
	case <-done:
	case <-shutdownCtx.Done():
		logger.Warn("force stopping gRPC server")
		grpcServer.Stop()
		<-done
	}
	agentServer.Shutdown()
	logger.Info("shutdown complete")
	if err != nil {
		os.Exit(1)
	}
}
