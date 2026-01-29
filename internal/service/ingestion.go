package service

import (
	"context"
	"encoding/json"
	"log/slog"

	pb "pulse/api/gen"
	"pulse/internal/storage"

	"github.com/IBM/sarama"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// IngestionService implements the gRPC IngestionServer interface.
// It holds necessary dependencies, such as a logger.
type IngestionService struct {
	pb.UnimplementedIngestionServer
	logger   *slog.Logger
	producer sarama.AsyncProducer //kafka producer
	topic    string
	store    *storage.RedisStore
}

// NewIngestionService creates a new instance of the service.
// This factory pattern allows us to inject dependencies like the logger.
func NewIngestionService(logger *slog.Logger, producer sarama.AsyncProducer, topic string, store *storage.RedisStore) *IngestionService {
	return &IngestionService{
		logger:   logger,
		producer: producer,
		topic:    topic,
		store:    store,
	}
}

// SendEvent handles the incoming gRPC request.
func (s *IngestionService) SendEvent(ctx context.Context, in *pb.EventRequest) (*pb.EventResponse, error) {
	// turn the Go Struct into bytes. JSON is easiest for now.
	data, err := json.Marshal(in)
	if err != nil {
		s.logger.Error("failed to marshal", "error", err)
		return nil, err
	}

	// Create the message
	msg := &sarama.ProducerMessage{
		Topic: s.topic,
		// ensure all events from "device-1" go to the same partition.
		Key:   sarama.StringEncoder(in.DeviceId),
		Value: sarama.ByteEncoder(data),
	}

	// Non-Blocking Send
	// We do NOT wait for Kafka to respond. We dump it into a Go Channel.
	// If the channel is full, we drop the message to save the server from crashing.
	select {
	case s.producer.Input() <- msg:
		return &pb.EventResponse{Success: true}, nil
	default:
		s.logger.Warn("kafka buffer full - dropping message")
		return &pb.EventResponse{Success: false}, nil
	}
}

func (s *IngestionService) GetDeviceStats(ctx context.Context, req *pb.DeviceStatsRequest) (*pb.DeviceStatsResponse, error) {
	if req.DeviceId == "" {
		return nil, status.Error(codes.InvalidArgument, "device_id is required")
	}

	count, err := s.store.GetCount(ctx, req.DeviceId)
	if err != nil {
		s.logger.Error("failed to fetch stats", "device_id", req.DeviceId, "error", err)
		return nil, status.Error(codes.Internal, "failed to retrieve data")
	}

	return &pb.DeviceStatsResponse{
		DeviceId:    req.DeviceId,
		TotalEvents: count,
	}, nil
}
