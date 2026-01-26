package main

import (
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	pb "pulse/api/gen"
	"pulse/internal/service"

	"google.golang.org/grpc"
)

func main() {
	// Configure structured JSON logging.
	// This is standard for modern Go applications as it is machine-readable.
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	// Define the port to listen on.
	port := ":50051"
	listener, err := net.Listen("tcp", port)
	if err != nil {
		logger.Error("failed to bind port", "port", port, "error", err)
		os.Exit(1)
	}

	// Create a new gRPC server instance.
	grpcServer := grpc.NewServer()

	// Initialize our business logic service and register it with the gRPC server.
	svc := service.NewIngestionService(logger)
	pb.RegisterIngestionServer(grpcServer, svc)

	// Create a channel to listen for OS signals (like Ctrl+C or Docker stop).
	// This ensures we can shut down the server cleanly.
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	// Start the server in a separate goroutine so it doesn't block the main thread.
	go func() {
		logger.Info("starting gRPC server", "address", port)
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
