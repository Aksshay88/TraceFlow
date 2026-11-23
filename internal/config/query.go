package config

import (
	"errors"
	"net"
	"net/url"
	"os"
	"strings"
)

type QueryAPI struct {
	Address        string
	PostgresDSN    string
	ParquetDir     string
	AllowedOrigins []string
}

func LoadQueryAPI() (QueryAPI, error) {
	dsn := os.Getenv("POSTGRES_DSN")
	if strings.TrimSpace(dsn) == "" {
		return QueryAPI{}, errors.New("POSTGRES_DSN is required")
	}
	host := os.Getenv("QUERY_API_BIND_HOST")
	if host == "" {
		host = "127.0.0.1"
	}
	p, err := port("QUERY_API_PORT", "8080")
	if err != nil {
		return QueryAPI{}, err
	}
	directory := os.Getenv("PARQUET_DATA_DIR")
	if strings.TrimSpace(directory) == "" {
		directory = "./data/telemetry"
	}
	var origins []string
	if list := strings.TrimSpace(os.Getenv("QUERY_API_ALLOWED_ORIGINS")); list != "" {
		for value := range strings.SplitSeq(list, ",") {
			origin := strings.TrimSpace(value)
			u, err := url.Parse(origin)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
				u.User != nil || origin != u.Scheme+"://"+u.Host || strings.Contains(u.Host, "*") {
				return QueryAPI{}, errors.New("QUERY_API_ALLOWED_ORIGINS must contain exact HTTP or HTTPS origins")
			}
			origins = append(origins, origin)
		}
	}
	return QueryAPI{
		Address: net.JoinHostPort(host, p), PostgresDSN: dsn, ParquetDir: directory, AllowedOrigins: origins,
	}, nil
}
