package config

import (
	"fmt"
	"os"
	"strings"

	"github.com/joho/godotenv"
)

type Config struct {
	AppPort       string
	KafkaBrokers  []string
	KafkaTopic    string
	RedisUrl      string
	ConsumerGroup string
}

func Load() (*Config, error) {
	_ = godotenv.Load()

	brokersStr := getEnv("KAFKA_BROKERS", "")
	if brokersStr == "" {
		return nil, fmt.Errorf("KAFKA_BROKERS environment variable is required")
	}
	// Handle comma-separated list ("host1:9092,host2:9092")
	brokers := strings.Split(brokersStr, ",")

	port := getEnv("APP_PORT", "50051")
	topic := getEnv("KAFKA_TOPIC", "pulse_events")
	redisUrl := getEnv("REDIS_URL", "localhost:6379")
	consumerGroup := getEnv("KAFKA_CONSUMER_GRUP", "pulse-group")

	return &Config{
		AppPort:       port,
		KafkaBrokers:  brokers,
		KafkaTopic:    topic,
		RedisUrl:      redisUrl,
		ConsumerGroup: consumerGroup,
	}, nil
}

func getEnv(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}
