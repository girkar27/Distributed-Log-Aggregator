package config

import (
	"flag"
	"os"
)

type Config struct {
	Port         string
	NATSUrl      string
	DatabaseURL  string
	IngestionURL string
}

func LoadConfig() *Config {
	cfg := &Config{}

	flag.StringVar(&cfg.Port, "port", getEnv("PORT", "8080"), "Service Port")
	flag.StringVar(&cfg.NATSUrl, "nats", getEnv("NATS_URL", "nats://localhost:4222"), "NATS Server URL")
	flag.StringVar(&cfg.DatabaseURL, "db", getEnv("DATABASE_URL", "postgres://postgres:password@localhost:5432/postgres?sslmode=disable"), "Database Connection URL")
	flag.StringVar(&cfg.IngestionURL, "ingestion-url", getEnv("INGESTION_URL", "http://localhost:8080"), "Ingestion Service URL")

	flag.Parse()
	return cfg
}

func getEnv(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}
