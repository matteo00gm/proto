package kafka

import (
	"fmt"
	"time"

	"github.com/IBM/sarama"
)

// NewProducer creates and configures a Kafka AsyncProducer.
// It encapsulates all the configuration logic (batching, timeouts, etc).
func NewProducer(brokers []string) (sarama.AsyncProducer, error) {
	config := sarama.NewConfig()

	// Fire and Forget
	config.Producer.Return.Successes = false
	config.Producer.Return.Errors = true

	// High-throughput Batching
	config.Producer.Flush.Messages = 500
	config.Producer.Flush.Frequency = 100 * time.Millisecond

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
