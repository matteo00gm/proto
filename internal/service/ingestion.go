package service

import (
	"context"
	"log/slog"

	pb "pulse/api/gen"
)

// IngestionService implements the gRPC IngestionServer interface.
// It holds necessary dependencies, such as a logger.
type IngestionService struct {
	pb.UnimplementedIngestionServer
	logger *slog.Logger
}

// NewIngestionService creates a new instance of the service.
// This factory pattern allows us to inject dependencies like the logger.
func NewIngestionService(logger *slog.Logger) *IngestionService {
	return &IngestionService{
		logger: logger,
	}
}

// SendEvent handles the incoming gRPC request.
func (s *IngestionService) SendEvent(ctx context.Context, in *pb.EventRequest) (*pb.EventResponse, error) {
	// In a high-throughput scenario, logging every request is expensive.
	// We will keep this log for now to verify functionality, but we will
	// remove or sample it when we move to high-load testing.
	s.logger.Info("processed event", "device_id", in.DeviceId, "value", in.Value)

	return &pb.EventResponse{Success: true}, nil
}
