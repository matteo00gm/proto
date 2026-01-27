package config

import (
	"fmt"
	"os"
	"strings"

	"github.com/joho/godotenv"
)

type Config struct {
	AppPort      string
	KafkaBrokers []string
	KafkaTopic   string
}

func Load() (*Config, error) {
	_ = godotenv.Load()

	port := os.Getenv("APP_PORT")
	if port == "" {
		port = "50051" // Default
	}

	brokersStr := os.Getenv("KAFKA_BROKERS")
	if brokersStr == "" {
		return nil, fmt.Errorf("KAFKA_BROKERS environment variable is required")
	}
	// Handle comma-separated list ("host1:9092,host2:9092")
	brokers := strings.Split(brokersStr, ",")

	topic := os.Getenv("KAFKA_TOPIC")
	if topic == "" {
		topic = "pulse_events"
	}

	return &Config{
		AppPort:      port,
		KafkaBrokers: brokers,
		KafkaTopic:   topic,
	}, nil
}
