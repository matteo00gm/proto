package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	Store       *storage.RedisStore
	Logger      *slog.Logger
	Counter     prometheus.Counter
	DlqProducer sarama.SyncProducer // Sync producer is safer for DLQs
	DlqTopic    string
}

func NewConsumerHandler(store *storage.RedisStore, logger *slog.Logger, counter prometheus.Counter, dlqProducer sarama.SyncProducer, dlqTopic string) *ConsumerHandler {
	return &ConsumerHandler{
		Store:       store,
		Logger:      logger,
		Counter:     counter,
		DlqProducer: dlqProducer,
		DlqTopic:    dlqTopic,
	}
}

func (h *ConsumerHandler) Setup(_ sarama.ConsumerGroupSession) error   { return nil }
func (h *ConsumerHandler) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

func RunConsumerLoop(ctx context.Context, group sarama.ConsumerGroup, topic string, handler sarama.ConsumerGroupHandler, logger *slog.Logger) {
	for {
		// Consume blocks until the session terminates (rebalance) or context is canceled
		if err := group.Consume(ctx, []string{topic}, handler); err != nil {
			// Ignore the error if we are just shutting down
			if errors.Is(err, sarama.ErrClosedConsumerGroup) {
				break
			}
			logger.Error("Consumer loop error", "error", err)
		}

		// If the context was canceled (Ctrl+C), exit the loop
		if ctx.Err() != nil {
			logger.Info("Context canceled, stopping consumer loop")
			break
		}
	}
}

// ConsumeClaim is called to process the massages when Consume is called
func (h *ConsumerHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				// Channel closed, exit normally
				return nil
			}

			// Process the message
			if err := h.processMessage(session, msg); err != nil {
				h.Logger.Error("Failed to process message - sending to DLQ", "error", err, "offset", msg.Offset)

				dlqMsg := &sarama.ProducerMessage{
					Topic: h.DlqTopic,
					Key:   sarama.ByteEncoder(msg.Key),
					Value: sarama.ByteEncoder(msg.Value),
					Headers: []sarama.RecordHeader{
						{Key: []byte("error_msg"), Value: []byte(err.Error())},
					},
				}

				if _, _, err := h.DlqProducer.SendMessage(dlqMsg); err != nil {
					// failed to process AND failed to save to DLQ.
					h.Logger.Error("Failed to send to DLQ - CRITICAL", "error", err)
					continue
				}

			} else {
				// Increment the Prometheus counter for successful messages
				h.Counter.Inc()
			}

			// mark the message as done for sarama to commit the offset in batch
			session.MarkMessage(msg, "")

		case <-session.Context().Done():
			return nil
		}
	}
}

func (h *ConsumerHandler) processMessage(session sarama.ConsumerGroupSession, msg *sarama.ConsumerMessage) error {
	var event pb.EventRequest
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		return fmt.Errorf("unmarshal failed: %w", err)
	}

	// Business Logic Validation
	if event.Value < 0 {
		return fmt.Errorf("negative value not allowed: %f", event.Value)
	}

	if err := h.Store.Incr(session.Context(), event.DeviceId); err != nil {
		return fmt.Errorf("redis incr failed: %w", err)
	}

	return nil
}
