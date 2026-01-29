package kafka

import (
	"errors"
	"fmt"
	"log/slog"

	"github.com/IBM/sarama"
)

// EnsureTopicExists checks if a topic exists and creates it if it doesn't.
// It returns nil if the topic was created or already exists.
func EnsureTopicExists(brokers []string, topic string, partitions int32, replication int16, logger *slog.Logger) error {
	// Create Admin Connection
	admin, err := sarama.NewClusterAdmin(brokers, sarama.NewConfig())
	if err != nil {
		return fmt.Errorf("failed to create cluster admin: %w", err)
	}
	defer func() {
		if err := admin.Close(); err != nil {
			logger.Warn("Failed to close cluster admin", "error", err)
		}
	}()

	// Define Topic Config
	detail := &sarama.TopicDetail{
		NumPartitions:     partitions,
		ReplicationFactor: replication,
	}

	// Create Topic
	err = admin.CreateTopic(topic, detail, false)
	if err != nil {
		if errors.Is(err, sarama.ErrTopicAlreadyExists) {
			logger.Info("Topic already exists", "topic", topic)
			return nil
		}
		return fmt.Errorf("failed to create topic %s: %w", topic, err)
	}

	logger.Info("Topic created successfully", "topic", topic)
	return nil
}
