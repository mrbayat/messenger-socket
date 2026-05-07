package config

import (
	"errors"
	"fmt"
	"strings"

	"github.com/go-viper/mapstructure/v2"
	"github.com/spf13/viper"
)

// Config is the top-level configuration object aggregating one struct per
// concern. Use Load to build it from env / .env.
type Config struct {
	App       AppConfig
	Postgres  PostgresConfig
	Redis     RedisConfig
	Kafka     KafkaConfig
	WebSocket WebSocketConfig
}

// Validate runs Validate on every sub-config and returns the first failure.
// Sub-config validators are responsible for naming the offending env var.
func (c Config) Validate() error {
	if err := c.App.Validate(); err != nil {
		return err
	}
	if err := c.Postgres.Validate(); err != nil {
		return err
	}
	if err := c.Redis.Validate(); err != nil {
		return err
	}
	if err := c.Kafka.Validate(); err != nil {
		return err
	}
	if err := c.WebSocket.Validate(); err != nil {
		return err
	}
	return nil
}

// envKeys lists every env var the app reads. Listing them explicitly gives
// us deterministic Viper bindings independent of struct-tag traversal.
var envKeys = []string{
	"APP_NAME", "APP_ENV", "APP_PORT",
	"POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_USER", "POSTGRES_PASSWORD",
	"POSTGRES_DB", "POSTGRES_MAX_CONNS", "POSTGRES_MIN_CONNS",
	"POSTGRES_MAX_CONN_LIFETIME", "POSTGRES_MAX_CONN_IDLE_TIME",
	"REDIS_ADDR", "REDIS_PASSWORD", "REDIS_DB",
	"REDIS_POOL_SIZE", "REDIS_MIN_IDLE_CONNS",
	"KAFKA_BROKERS", "KAFKA_CLIENT_ID", "KAFKA_CONSUMER_GROUP",
	"KAFKA_SASL_ENABLED", "KAFKA_SASL_MECHANISM",
	"KAFKA_SASL_USERNAME", "KAFKA_SASL_PASSWORD",
	"KAFKA_TLS_ENABLED", "KAFKA_TLS_INSECURE_SKIP_VERIFY",
	"WS_PATH", "WS_PING_INTERVAL", "WS_PING_TIMEOUT",
	"WS_MAX_MESSAGE_SIZE", "WS_WRITE_BUFFER_SIZE", "WS_READ_BUFFER_SIZE",
	"WS_WRITE_TIMEOUT", "WS_HANDSHAKE_TIMEOUT",
	"WS_SEND_QUEUE_SIZE", "WS_REGISTRY_SHARDS",
	"WS_CORS_ALLOWED_ORIGINS", "WS_CORS_ALLOW_CREDENTIALS",
	"WS_ADAPTER_CHANNEL_PREFIX", "WS_ADAPTER_PUBSUB_BUFFER",
}

// Load reads configuration from `.env` (when present) and the OS environment,
// unmarshals it into Config, and validates it. Real-environment values always
// win over `.env` so production deployments can override without editing files.
func Load() (*Config, error) {
	v := viper.New()
	v.SetConfigFile(".env")
	v.SetConfigType("env")
	v.AutomaticEnv()

	for _, k := range envKeys {
		if err := v.BindEnv(k); err != nil {
			return nil, fmt.Errorf("config: bind env %q: %w", k, err)
		}
	}

	if err := v.ReadInConfig(); err != nil {
		// A missing .env is fine in production where env vars are injected
		// by the orchestrator. Any other read error is fatal.
		var notFound viper.ConfigFileNotFoundError
		if !errors.As(err, &notFound) {
			return nil, fmt.Errorf("config: read .env: %w", err)
		}
	}

	cfg := &Config{}
	decode := func(c *mapstructure.DecoderConfig) {
		c.DecodeHook = mapstructure.ComposeDecodeHookFunc(
			mapstructure.StringToTimeDurationHookFunc(),
			mapstructure.StringToSliceHookFunc(","),
		)
	}

	if err := v.Unmarshal(&cfg.App, decode); err != nil {
		return nil, fmt.Errorf("config: decode app: %w", err)
	}
	if err := v.Unmarshal(&cfg.Postgres, decode); err != nil {
		return nil, fmt.Errorf("config: decode postgres: %w", err)
	}
	if err := v.Unmarshal(&cfg.Redis, decode); err != nil {
		return nil, fmt.Errorf("config: decode redis: %w", err)
	}
	if err := v.Unmarshal(&cfg.Kafka, decode); err != nil {
		return nil, fmt.Errorf("config: decode kafka: %w", err)
	}
	if err := v.Unmarshal(&cfg.WebSocket, decode); err != nil {
		return nil, fmt.Errorf("config: decode websocket: %w", err)
	}

	cfg.Kafka.Brokers = trimAll(cfg.Kafka.Brokers)
	cfg.WebSocket.CORSAllowedOrigins = trimAll(cfg.WebSocket.CORSAllowedOrigins)

	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// trimAll strips whitespace around each element so "a, b ,c" parses cleanly.
func trimAll(in []string) []string {
	out := make([]string, 0, len(in))
	for _, s := range in {
		if t := strings.TrimSpace(s); t != "" {
			out = append(out, t)
		}
	}
	return out
}

// AppCfg, PostgresCfg, RedisCfg, KafkaCfg are tiny accessors used by Wire to
// bind sub-configs without forcing every adapter to depend on the whole
// Config struct. Keeping them as functions (rather than methods) lets Wire
// register them as providers directly.
func AppCfg(c *Config) AppConfig             { return c.App }
func PostgresCfg(c *Config) PostgresConfig   { return c.Postgres }
func RedisCfg(c *Config) RedisConfig         { return c.Redis }
func KafkaCfg(c *Config) KafkaConfig         { return c.Kafka }
func WebSocketCfg(c *Config) WebSocketConfig { return c.WebSocket }
