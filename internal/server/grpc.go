package server

import (
	"log/slog"

	pb "pulse/api/gen"
	"pulse/internal/observability"

	"google.golang.org/grpc"
)

// NewGRPCServer creates a pre-configured gRPC server with logging, metrics, and the service registered.
func NewGRPCServer(ingestionService pb.IngestionServer, logger *slog.Logger) *grpc.Server {
	// Interceptors automatically measure traffic
	unaryInt, streamInt := observability.GetInterceptors()

	// Create gRPC server with injected interceptors
	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(unaryInt),
		grpc.StreamInterceptor(streamInt),
	)

	// Register the Business Logic
	pb.RegisterIngestionServer(grpcServer, ingestionService)

	// Register Prometheus Metrics for gRPC
	observability.RegisterPrometheus(grpcServer)

	logger.Info("gRPC server initialized with interceptors and metrics")

	return grpcServer
}
