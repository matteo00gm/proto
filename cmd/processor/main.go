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
		"redis", cfg.RedisUrl,
	)

	// Connect to Redis
	store, err := storage.NewRedisStore(cfg.RedisUrl)
	if err != nil {
		logger.Error("failed to connect to redis", "error", err)
		os.Exit(1)
	}
	defer store.Close()

	observability.StartMetricsServer(":2112", store, logger)

	// Create the custom counter
	eventsCounter := observability.NewProcessorMetrics()

	// Create Kafka Consumer Group
	group, err := kafka.NewConsumerGroup(cfg.KafkaBrokers, cfg.ConsumerGroup)
	if err != nil {
		logger.Error("failed to create kafka consumer", "error", err)
		os.Exit(1)
	}
	defer group.Close()

	// Define the logic that runs for every message.
	handler := kafka.NewConsumerHandler(store, logger, eventsCounter)

	// Run the Loop until user stops it
	ctx, cancel := context.WithCancel(context.Background())

	// Handle Ctrl+C for graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		logger.Warn("shutting down...")
		cancel() // Stop the loop
	}()

	logger.Info("Consumer started", "topic", cfg.KafkaTopic)

	// The Consume loop recreates the session if a rebalance happens.
	for {
		if err := group.Consume(ctx, []string{cfg.KafkaTopic}, handler); err != nil {
			logger.Error("consume loop error", "error", err)
		}
		// If context is canceled (Ctrl+C), break the loop
		if ctx.Err() != nil {
			break
		}
	}
}
