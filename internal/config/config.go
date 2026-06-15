package config

import (
	"fmt"

	"github.com/caarlos0/env/v11"
	"github.com/joho/godotenv"
)

type Config struct {
	KafkaBrokers       []string `env:"KAFKA_BROKERS,required"`
	KafkaGroupID       string   `env:"KAFKA_GROUP_ID,required"`
	KafkaCommandsTopic string   `env:"KAFKA_COMMANDS_TOPIC,required"`
	KafkaEventsTopic   string   `env:"KAFKA_EVENTS_TOPIC,required"`
}

func Load() (*Config, error) {
	_ = godotenv.Load(".env")

	cfg := &Config{}
	if err := env.Parse(cfg); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	return cfg, nil
}
