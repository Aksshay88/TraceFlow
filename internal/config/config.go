// Package config loads environment settings shared by TraceFlow services.
package config

import (
	"errors"
	"os"
	"strings"
)

// Config holds the connection settings for the local infrastructure.
type Config struct {
	KafkaBrokers []string
	PostgresDSN  string
}

// Load reads the Kafka broker list and PostgreSQL connection string.
func Load() (Config, error) {
	brokers := strings.Split(os.Getenv("KAFKA_BROKERS"), ",")
	for i, broker := range brokers {
		brokers[i] = strings.TrimSpace(broker)
		if brokers[i] == "" {
			return Config{}, errors.New("KAFKA_BROKERS must contain a comma-separated list of non-empty addresses")
		}
	}

	dsn := os.Getenv("POSTGRES_DSN")
	if strings.TrimSpace(dsn) == "" {
		return Config{}, errors.New("POSTGRES_DSN is required")
	}

	return Config{KafkaBrokers: brokers, PostgresDSN: dsn}, nil
}
