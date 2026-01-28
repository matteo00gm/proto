package main

import (
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	pb "pulse/api/gen"
	"pulse/internal/config"
	"pulse/internal/kafka"
	"pulse/internal/observability"
	"pulse/internal/service"

	"google.golang.org/grpc"
)

func main() {
	// Configure structured JSON logging.
	// This is standard for modern Go applications as it is machine-readable.
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	cfg, err := config.Load()
	if err != nil {
		logger.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	//kafka producer
	producer, err := kafka.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		logger.Error("failed to initialize kafka", "error", err)
		os.Exit(1)
	}
	defer producer.Close()

	// handle producer errors
	go func() {
		for err := range producer.Errors() {
			logger.Error("kafka write error", "err", err)
		}
	}()

	// Start Prometeus setup
	// interceptors automatically measure traffic
	unaryInt, streamInt := observability.GetInterceptors()

	// create gRPC server with injected interceptors
	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(unaryInt),
		grpc.StreamInterceptor(streamInt),
	)

	observability.RegisterPrometheus(grpcServer)

	// start http server for Prometheus
	observability.StartMetricsServer(":2112", nil, logger)
	// End Prometeus setup

	// Initialize our business logic service and register it with the gRPC server.
	ingestionService := service.NewIngestionService(logger, producer, cfg.KafkaTopic)
	pb.RegisterIngestionServer(grpcServer, ingestionService)

	addr := fmt.Sprintf(":%s", cfg.AppPort)
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		logger.Error("failed to listen", "error", err)
		os.Exit(1)
	}

	// Create a channel to listen for OS signals (like Ctrl+C or Docker stop).
	// This ensures we can shut down the server cleanly.
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	// Start the server in a separate goroutine so it doesn't block the main thread.
	go func() {
		logger.Info("starting gRPC server", "address", addr)
		if err := grpcServer.Serve(listener); err != nil {
			logger.Error("server failed", "error", err)
		}
	}()

	// Block here until an OS signal is received.
	<-stop
	logger.Info("shutting down server...")

	// GracefulStop waits for pending RPCs to finish before closing connections.
	grpcServer.GracefulStop()
	logger.Info("server stopped")
}
