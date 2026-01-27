package main

import (
	"fmt"
	"log/slog"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"syscall"

	pb "pulse/api/gen"
	"pulse/internal/config"
	"pulse/internal/kafka"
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

	// http server for pprof
	go func() {
		logger.Info("starting pprof server", "addr", "localhost:6060")
		if err := http.ListenAndServe("localhost:6060", nil); err != nil {
			logger.Error("pprof failed", "error", err)
		}
	}()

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

	addr := fmt.Sprintf(":%s", cfg.AppPort)
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		logger.Error("failed to listen", "error", err)
		os.Exit(1)
	}

	// Create a new gRPC server instance.
	grpcServer := grpc.NewServer()

	// Initialize our business logic service and register it with the gRPC server.
	svc := service.NewIngestionService(logger, producer, cfg.KafkaTopic)
	pb.RegisterIngestionServer(grpcServer, svc)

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
