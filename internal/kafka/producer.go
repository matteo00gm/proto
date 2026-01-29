package kafka

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/IBM/sarama"
)

// NewProducer creates and configures a Kafka AsyncProducer.
// It encapsulates all the configuration logic (batching, timeouts, etc).
func newProducer(brokers []string) (sarama.AsyncProducer, error) {
	config := sarama.NewConfig()

	// Fire and Forget
	config.Producer.Return.Successes = false
	config.Producer.Return.Errors = true

	// High-throughput Batching: Send every 500ms, or 100ms or when we have 1MB of data in memory
	config.Producer.Flush.Messages = 500
	config.Producer.Flush.Frequency = 100 * time.Millisecond
	config.Producer.Flush.Bytes = 1024 * 1024

	config.ChannelBufferSize = 2000

	// Compression Commented out for local
	// config.Producer.Compression = sarama.CompressionSnappy

	// Connect
	producer, err := sarama.NewAsyncProducer(brokers, config)
	if err != nil {
		// Wrap the error so we know WHERE it failed
		return nil, fmt.Errorf("kafka connection failed: %w", err)
	}

	return producer, nil
}

func InitProducer(brokers []string, logger *slog.Logger) (sarama.AsyncProducer, error) {
	// Create Kafka Producer
	producer, err := newProducer(brokers)
	if err != nil {
		return nil, fmt.Errorf("failed to create kafka producer: %w", err)
	}

	// handle producer errors
	go func() {
		for err := range producer.Errors() {
			logger.Error("kafka write error", "error", err)
		}
	}()

	return producer, nil
}
