package kafka

import (
	"fmt"
	"log/slog"

	"github.com/IBM/sarama"
)

// InitProcessor handles all Kafka setup for the processor service.
// It returns the ConsumerGroup and the DLQ Producer, or an error.
func InitProcessor(brokers []string, groupID, dlqTopic string, logger *slog.Logger) (sarama.ConsumerGroup, sarama.SyncProducer, error) {

	// Default to 1 partition/replica for DLQ as it's low throughput
	if err := EnsureTopicExists(brokers, dlqTopic, 1, 1, logger); err != nil {
		return nil, nil, fmt.Errorf("failed to ensure DLQ topic: %w", err)
	}

	// Create DLQ Producer
	dlqConfig := sarama.NewConfig()
	dlqConfig.Producer.Return.Successes = true

	dlqProducer, err := sarama.NewSyncProducer(brokers, dlqConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create DLQ producer: %w", err)
	}

	// Create Main Consumer Group
	group, err := NewConsumerGroup(brokers, groupID)
	if err != nil {
		dlqProducer.Close()
		return nil, nil, fmt.Errorf("failed to create consumer group: %w", err)
	}

	return group, dlqProducer, nil
}
