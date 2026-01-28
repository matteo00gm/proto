package kafka

import (
	"encoding/json"
	"log/slog"
	"pulse/internal/storage"

	pb "pulse/api/gen"

	"github.com/IBM/sarama"
	"github.com/prometheus/client_golang/prometheus"
)

func NewConsumerGroup(brokers []string, groupID string) (sarama.ConsumerGroup, error) {
	config := sarama.NewConfig()

	// Start from the oldest offset if no previous offset is found
	config.Consumer.Offsets.Initial = sarama.OffsetOldest

	return sarama.NewConsumerGroup(brokers, groupID, config)
}

type ConsumerHandler struct {
	Store   *storage.RedisStore
	Logger  *slog.Logger
	Counter prometheus.Counter
}

func NewConsumerHandler(store *storage.RedisStore, logger *slog.Logger, counter prometheus.Counter) *ConsumerHandler {
	return &ConsumerHandler{
		Store:   store,
		Logger:  logger,
		Counter: counter,
	}
}

func (h *ConsumerHandler) Setup(_ sarama.ConsumerGroupSession) error   { return nil }
func (h *ConsumerHandler) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

// ConsumeClaim is called to process the massages when sarama.ConsumerGroup.Consume is called
func (h *ConsumerHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				// Channel closed, exit normally
				return nil
			}

			// Parse the message
			var event pb.EventRequest
			if err := json.Unmarshal(msg.Value, &event); err != nil {
				h.Logger.Error("failed to unmarshal the message", "error", err)
				continue
			}

			// Write to Redis
			if err := h.Store.Incr(session.Context(), event.DeviceId); err != nil {
				h.Logger.Error("failed to increment redis", "error", err)
			}

			// Increment the Prometheus counter
			h.Counter.Inc()

			// mark the message as done for sarama to commit the offset in batch
			session.MarkMessage(msg, "")

		case <-session.Context().Done():
			return nil
		}
	}
}
