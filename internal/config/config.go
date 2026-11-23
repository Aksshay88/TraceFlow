// Package config loads environment settings shared by TraceFlow services.
package config

import (
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
)

// Config holds the connection settings for the local infrastructure.
type Config struct {
	KafkaBrokers []string
	PostgresDSN  string
}

// Load reads the Kafka broker list and PostgreSQL connection string.
func Load() (Config, error) {
	brokers, err := kafkaBrokers()
	if err != nil {
		return Config{}, err
	}

	dsn := os.Getenv("POSTGRES_DSN")
	if strings.TrimSpace(dsn) == "" {
		return Config{}, errors.New("POSTGRES_DSN is required")
	}

	return Config{KafkaBrokers: brokers, PostgresDSN: dsn}, nil
}

// Ingestor holds runtime settings for the OTLP receiver.
type Ingestor struct {
	KafkaBrokers []string
	GRPCAddress  string
	HTTPAddress  string
}

// LoadIngestor reads settings for the OTLP receiver and diagnostics server.
func LoadIngestor() (Ingestor, error) {
	brokers, err := kafkaBrokers()
	if err != nil {
		return Ingestor{}, err
	}
	host := os.Getenv("INGESTOR_BIND_HOST")
	if host == "" {
		host = "127.0.0.1"
	}
	grpcPort, err := port("OTLP_GRPC_PORT", "4317")
	if err != nil {
		return Ingestor{}, err
	}
	httpPort, err := port("INGESTOR_HTTP_PORT", "8081")
	if err != nil {
		return Ingestor{}, err
	}
	if grpcPort == httpPort {
		return Ingestor{}, errors.New("OTLP_GRPC_PORT and INGESTOR_HTTP_PORT must differ")
	}
	return Ingestor{
		KafkaBrokers: brokers,
		GRPCAddress:  net.JoinHostPort(host, grpcPort),
		HTTPAddress:  net.JoinHostPort(host, httpPort),
	}, nil
}

func kafkaBrokers() ([]string, error) {
	brokers := strings.Split(os.Getenv("KAFKA_BROKERS"), ",")
	for i, broker := range brokers {
		brokers[i] = strings.TrimSpace(broker)
		if brokers[i] == "" {
			return nil, errors.New("KAFKA_BROKERS must contain a comma-separated list of non-empty addresses")
		}
	}
	return brokers, nil
}

func port(key, fallback string) (string, error) {
	value := os.Getenv(key)
	if value == "" {
		return fallback, nil
	}
	n, err := strconv.ParseUint(value, 10, 16)
	if err != nil || n == 0 {
		return "", fmt.Errorf("%s must be a port from 1 to 65535", key)
	}
	return strconv.FormatUint(n, 10), nil
}
