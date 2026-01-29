package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/joho/godotenv"
)

type Config struct {
	AppPort            string
	HttpPort           string
	MetricsPort        string
	KafkaBrokers       []string
	KafkaTopic         string
	KafkaDlqTopic      string
	KafkaConsumerGroup string
	RedisUrl           string
	ServerAddr         string
	Workers            int
	DurationStr        string
}

func Load() (*Config, error) {
	_ = godotenv.Load()

	brokersStr := getEnv("KAFKA_BROKERS", "")
	if brokersStr == "" {
		return nil, fmt.Errorf("KAFKA_BROKERS environment variable is required")
	}
	// Handle comma-separated list ("host1:9092,host2:9092")
	kafkaBrokers := strings.Split(brokersStr, ",")

	appPort := getEnv("APP_PORT", ":50051")
	httpPort := getEnv("HTTP_PORT", ":8080")
	kafkaTopic := getEnv("KAFKA_TOPIC", "pulse_events")
	kafkaDlqTopic := getEnv("KAFKA_DLQ_TOPIC", "pulse_events_dlq")
	redisUrl := getEnv("REDIS_URL", "localhost:6379")
	kafkaConsumerGroup := getEnv("KAFKA_CONSUMER_GRUP", "pulse-group")
	metricsPort := getEnv("METRICS_PORT", ":2112")
	serverAddr := getEnv("SERVER_ADDR", "server:50051")
	workers := getEnvInt("WORKERS", 5)
	durationStr := getEnv("DURATION", "30s")

	return &Config{
		AppPort:            appPort,
		HttpPort:           httpPort,
		MetricsPort:        metricsPort,
		KafkaBrokers:       kafkaBrokers,
		KafkaTopic:         kafkaTopic,
		KafkaDlqTopic:      kafkaDlqTopic,
		KafkaConsumerGroup: kafkaConsumerGroup,
		RedisUrl:           redisUrl,
		ServerAddr:         serverAddr,
		Workers:            workers,
		DurationStr:        durationStr,
	}, nil
}

func getEnv(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	valStr := os.Getenv(key)
	if valStr == "" {
		return fallback
	}
	val, err := strconv.Atoi(valStr)
	if err != nil {
		return fallback
	}
	return val
}
