package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"pulse/internal/config"
	"pulse/internal/kafka"
	"pulse/internal/observability"
	"pulse/internal/storage"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	// Load Envs
	cfg, err := config.Load()
	if err != nil {
		logger.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	logger.Info("Starting Processor",
		"brokers", cfg.KafkaBrokers,
		"topic", cfg.KafkaTopic,
		"dlqTopic", cfg.KafkaDlqTopic,
		"redis", cfg.RedisUrl,
	)

	// Kafka Setup
	consumerGroup, dlqProducer, err := kafka.InitProcessor(cfg.KafkaBrokers, cfg.KafkaConsumerGroup, cfg.KafkaDlqTopic, logger)
	if err != nil {
		logger.Error("Kafka initialization failed", "error", err)
		os.Exit(1)
	}
	defer consumerGroup.Close()
	defer dlqProducer.Close()

	// Connect to Redis
	store, err := storage.NewRedisStore(cfg.RedisUrl)
	if err != nil {
		logger.Error("failed to connect to redis", "error", err)
		os.Exit(1)
	}
	defer store.Close()

	// Start Metrics Server for Prometheus
	observability.StartMetricsServer(cfg.MetricsPort, store, logger)
	// Create the custom counter
	eventsCounter := observability.NewProcessorMetrics()

	// Define the logic that runs for every message.
	handler := kafka.NewConsumerHandler(store, logger, eventsCounter, dlqProducer, cfg.KafkaDlqTopic)

	// Run the Loop until user stops it
	ctx, cancel := context.WithCancel(context.Background())

	// Handle shutdown gracefully
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		logger.Warn("shutting down...")
		cancel() // Stop the loop
	}()

	logger.Info("Consumer started", "topic", cfg.KafkaTopic)
	kafka.RunConsumerLoop(ctx, consumerGroup, cfg.KafkaTopic, handler, logger)
}
