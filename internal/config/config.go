package config

import (
	"errors"
	"fmt"

	"github.com/spf13/viper"
)

type Config struct {
	Temporal TemporalConfig
	Storage  StorageConfig
}

type TemporalConfig struct {
	Address string
}

type StorageConfig struct {
	Type     string
	Redis    RedisConfig
	Postgres PostgresConfig
	GCS      GCSConfig
}

type RedisConfig struct {
	Address string
}

type PostgresConfig struct {
	DSN string
}

type GCSConfig struct {
	Bucket          string
	CredentialsFile string
}

func (c *Config) Validate() error {
	var errs error

	if c.Temporal.Address == "" {
		errs = errors.Join(errs, errors.New("temporal.address is required"))
	}

	switch c.Storage.Type {
	case "redis":
		if c.Storage.Redis.Address == "" {
			errs = errors.Join(errs, errors.New("storage.redis.address is required"))
		}
	case "postgres":
		if c.Storage.Postgres.DSN == "" {
			errs = errors.Join(errs, errors.New("storage.postgres.dsn is required"))
		}
	case "gcs":
		if c.Storage.GCS.Bucket == "" {
			errs = errors.Join(errs, errors.New("storage.gcs.bucket is required"))
		}
	case "":
		errs = errors.Join(errs, errors.New("storage.type is required"))
	default:
		errs = errors.Join(errs, fmt.Errorf("unknown storage.type: %s", c.Storage.Type))
	}

	return errs
}

// Load reads a TOML config file and unmarshals it into a Config struct.
func Load(path string) (*Config, error) {
	v := viper.New()
	v.SetConfigFile(path)
	v.SetConfigType("toml")

	v.SetDefault("temporal.address", "localhost:7233")
	v.SetDefault("storage.type", "redis")
	v.SetDefault("storage.redis.address", "localhost:6379")
	v.SetDefault("storage.postgres.dsn", "postgres://postgres:postgres@localhost:5432/test?sslmode=disable")

	if err := v.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("reading config file: %w", err)
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("unmarshaling config: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validating config: %w", err)
	}

	return &cfg, nil
}
