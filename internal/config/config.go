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
	PprofUrl      string
	RedisAddr     string
	ConsumerGroup string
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

	pprofUrl := os.Getenv("PPROF_URL")
	if pprofUrl == "" {
		pprofUrl = "localhost:6060"
	}

	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}

	consumerGroup := os.Getenv("KAFKA_CONSUMER_GRUP")
	if consumerGroup == "" {
		consumerGroup = "pulse-group"
	}

	return &Config{
		AppPort:       port,
		KafkaBrokers:  brokers,
		KafkaTopic:    topic,
		PprofUrl:      pprofUrl,
		RedisAddr:     redisAddr,
		ConsumerGroup: consumerGroup,
	}, nil
}
