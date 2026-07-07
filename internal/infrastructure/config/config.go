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
	App          AppConfig
	Redis        RedisConfig
	Kafka        KafkaConfig
	SocketIO     SocketIOConfig
	GRPC         GRPCConfig
	AsyncRunner  AsyncRunnerConfig
	Cassandra    CassandraConfig
	DeviceReplay DeviceReplayConfig
	Bootstrap    BootstrapConfig
	Identify     IdentifyConfig
	Auth         AuthConfig
	JWT          JWTConfig
}

// Validate runs Validate on every sub-config and returns the first failure.
// Sub-config validators are responsible for naming the offending env var.
func (c Config) Validate() error {
	if err := c.App.Validate(); err != nil {
		return err
	}
	if err := c.Redis.Validate(); err != nil {
		return err
	}
	if err := c.Kafka.Validate(); err != nil {
		return err
	}
	if err := c.SocketIO.Validate(); err != nil {
		return err
	}
	if err := c.GRPC.Validate(); err != nil {
		return err
	}
	if err := c.AsyncRunner.Validate(); err != nil {
		return err
	}
	if err := c.DeviceReplay.Validate(); err != nil {
		return err
	}
	if err := c.Cassandra.Validate(); err != nil {
		return err
	}
	return nil
}

// envKeys lists every env var the app reads. Listing them explicitly gives
// us deterministic Viper bindings independent of struct-tag traversal.
var envKeys = []string{
	"APP_NAME", "APP_ENV", "APP_PORT",
	"REDIS_ADDR", "REDIS_PASSWORD", "REDIS_DB",
	"REDIS_POOL_SIZE", "REDIS_MIN_IDLE_CONNS",
	"KAFKA_BROKERS", "KAFKA_CLIENT_ID", "KAFKA_CONSUMER_GROUP",
	"KAFKA_SASL_ENABLED", "KAFKA_SASL_MECHANISM",
	"KAFKA_SASL_USERNAME", "KAFKA_SASL_PASSWORD",
	"KAFKA_TLS_ENABLED", "KAFKA_TLS_INSECURE_SKIP_VERIFY",
	"SOCKETIO_PATH", "SOCKETIO_PING_INTERVAL", "SOCKETIO_PING_TIMEOUT",
	"SOCKETIO_MAX_HTTP_BUFFER_SIZE", "SOCKETIO_TRANSPORT_WEBSOCKET_ONLY",
	"SOCKETIO_CORS_ALLOWED_ORIGINS", "SOCKETIO_CORS_ALLOW_CREDENTIALS",
	"SOCKETIO_ADAPTER_CHANNEL_PREFIX",
	"USER_PRESENCE_GRPC_HOST", "USER_PRESENCE_GRPC_PORT",
	"USER_PRESENCE_GRPC_API_KEY", "USER_PRESENCE_GRPC_TIMEOUT",
	"USER_PRESENCE_GRPC_KEEPALIVE_TIME", "USER_PRESENCE_GRPC_KEEPALIVE_TIMEOUT",
	"USER_PRESENCE_GRPC_KEEPALIVE_PERMIT_WITHOUT_STREAM",
	"USER_PRESENCE_GRPC_INSECURE",
	"USER_ACCOUNT_GRPC_HOST", "USER_ACCOUNT_GRPC_PORT",
	"USER_ACCOUNT_GRPC_API_KEY", "USER_ACCOUNT_GRPC_TIMEOUT",
	"USER_ACCOUNT_GRPC_KEEPALIVE_TIME", "USER_ACCOUNT_GRPC_KEEPALIVE_TIMEOUT",
	"USER_ACCOUNT_GRPC_KEEPALIVE_PERMIT_WITHOUT_STREAM",
	"USER_ACCOUNT_GRPC_INSECURE",
	"GROUP_CHAT_GRPC_HOST", "GROUP_CHAT_GRPC_PORT",
	"GROUP_CHAT_GRPC_API_KEY", "GROUP_CHAT_GRPC_TIMEOUT",
	"GROUP_CHAT_GRPC_KEEPALIVE_TIME", "GROUP_CHAT_GRPC_KEEPALIVE_TIMEOUT",
	"GROUP_CHAT_GRPC_KEEPALIVE_PERMIT_WITHOUT_STREAM",
	"GROUP_CHAT_GRPC_INSECURE",
	"MEDIA_GRPC_HOST", "MEDIA_GRPC_PORT",
	"MEDIA_GRPC_API_KEY", "MEDIA_GRPC_TIMEOUT",
	"MEDIA_GRPC_KEEPALIVE_TIME", "MEDIA_GRPC_KEEPALIVE_TIMEOUT",
	"MEDIA_GRPC_KEEPALIVE_PERMIT_WITHOUT_STREAM",
	"MEDIA_GRPC_INSECURE",
	"USER_DEVICE_CACHE_GRPC_HOST", "USER_DEVICE_CACHE_GRPC_PORT",
	"USER_DEVICE_CACHE_GRPC_API_KEY", "USER_DEVICE_CACHE_GRPC_TIMEOUT",
	"USER_DEVICE_CACHE_GRPC_KEEPALIVE_TIME", "USER_DEVICE_CACHE_GRPC_KEEPALIVE_TIMEOUT",
	"USER_DEVICE_CACHE_GRPC_KEEPALIVE_PERMIT_WITHOUT_STREAM",
	"USER_DEVICE_CACHE_GRPC_INSECURE",
	"ASYNC_RUNNER_TASK_TIMEOUT", "ASYNC_RUNNER_SHUTDOWN_GRACE",
	"ASYNC_RUNNER_WORKERS", "ASYNC_RUNNER_QUEUE_SIZE",
	"DEVICE_REPLAY_BATCH_SIZE",
	"BOOTSTRAP_SCOPE_WINDOW_HOURS",
	"CHATS_BATCH_SIZE",
	"IDENTIFY_HEARTBEAT_INTERVAL_MS",
	"IDENTIFY_INITIAL_DELAY_MS",
	"IDENTIFY_MAX_DELAY_MS",
	"IDENTIFY_BACKOFF_MULTIPLIER",
	"IDENTIFY_JITTER_PERCENTAGE",
	"IDENTIFY_MAX_ATTEMPTS",
	"ACCESS_TOKEN_EXPIRY_GRACE_PERIOD",
	"JWT_MOBILE_ACCESS_SECRET",
	"CASSANDRA_HOSTS", "CASSANDRA_PORT",
	"CASSANDRA_KEYSPACE", "CASSANDRA_DATACENTER",
	"CASSANDRA_USERNAME", "CASSANDRA_PASSWORD",
	"CASSANDRA_TLS_ENABLED", "CASSANDRA_TLS_CA_PATH",
	"CASSANDRA_TLS_CERT_PATH", "CASSANDRA_TLS_KEY_PATH",
	"CASSANDRA_TLS_INSECURE_SKIP_VERIFY",
	"CASSANDRA_CONSISTENCY", "CASSANDRA_SERIAL_CONSISTENCY",
	"CASSANDRA_CONNECT_TIMEOUT", "CASSANDRA_TIMEOUT", "CASSANDRA_WRITE_TIMEOUT",
	"CASSANDRA_NUM_CONNS",
	"CASSANDRA_REPLICATION_FACTOR",
	"CASSANDRA_RETRY_NUM_RETRIES",
	"CASSANDRA_RETRY_MIN_INTERVAL", "CASSANDRA_RETRY_MAX_INTERVAL",
}

// loadGRPCService reads one gRPC service block from v using the given
// env prefix (e.g. "USER_PRESENCE_GRPC"). Adding a new service is a
// single call in Load() — no schema change in this file.
func loadGRPCService(v *viper.Viper, prefix string) GRPCServiceConfig {
	return GRPCServiceConfig{
		Host:                         v.GetString(prefix + "_HOST"),
		Port:                         v.GetInt(prefix + "_PORT"),
		APIKey:                       v.GetString(prefix + "_API_KEY"),
		Timeout:                      v.GetDuration(prefix + "_TIMEOUT"),
		KeepaliveTime:                v.GetDuration(prefix + "_KEEPALIVE_TIME"),
		KeepaliveTimeout:             v.GetDuration(prefix + "_KEEPALIVE_TIMEOUT"),
		KeepalivePermitWithoutStream: v.GetBool(prefix + "_KEEPALIVE_PERMIT_WITHOUT_STREAM"),
		Insecure:                     v.GetBool(prefix + "_INSECURE"),
	}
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
		var notFound viper.ConfigFileNotFoundError
		if !errors.As(err, &notFound) {
			return nil, fmt.Errorf("config: read .env: %w", err)
		}
	}

	// Defaults applied via Viper so unset env vars use the
	// project-wide convention rather than per-field zero values.
	// DeviceReplay.BatchSize default = 100 matches the value the
	// Phase 3 substrate was built against (production-neutral
	// when the env var is unset).
	v.SetDefault("DEVICE_REPLAY_BATCH_SIZE", 100)
	// Bootstrap sync-scope window default — 24h when the env var is
	// unset (see BootstrapConfig.ScopeWindowHours).
	v.SetDefault("BOOTSTRAP_SCOPE_WINDOW_HOURS", 24)
	// Chats-per-batch default — 5 when the env var is unset (see
	// BootstrapConfig.ChatsBatchSize). Drives totalBatches on accept.
	v.SetDefault("CHATS_BATCH_SIZE", 5)
	// IDENTIFY_ACK config defaults (see IdentifyConfig). Base heartbeat
	// + the client's reconnect backoff policy. MaxAttempts default 0 =
	// unlimited.
	v.SetDefault("IDENTIFY_HEARTBEAT_INTERVAL_MS", 30000)
	v.SetDefault("IDENTIFY_INITIAL_DELAY_MS", 1000)
	v.SetDefault("IDENTIFY_MAX_DELAY_MS", 30000)
	v.SetDefault("IDENTIFY_BACKOFF_MULTIPLIER", 2)
	v.SetDefault("IDENTIFY_JITTER_PERCENTAGE", 20)
	v.SetDefault("IDENTIFY_MAX_ATTEMPTS", 0)
	// Per-event access-token expiry grace window (see AuthConfig).
	// Default 2m when the env var is unset. Parsed as a Go duration by
	// the StringToTimeDurationHookFunc decode hook below.
	v.SetDefault("ACCESS_TOKEN_EXPIRY_GRACE_PERIOD", "3m")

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
	if err := v.Unmarshal(&cfg.Redis, decode); err != nil {
		return nil, fmt.Errorf("config: decode redis: %w", err)
	}
	if err := v.Unmarshal(&cfg.Kafka, decode); err != nil {
		return nil, fmt.Errorf("config: decode kafka: %w", err)
	}
	if err := v.Unmarshal(&cfg.SocketIO, decode); err != nil {
		return nil, fmt.Errorf("config: decode socketio: %w", err)
	}
	if err := v.Unmarshal(&cfg.AsyncRunner, decode); err != nil {
		return nil, fmt.Errorf("config: decode async-runner: %w", err)
	}
	if err := v.Unmarshal(&cfg.DeviceReplay, decode); err != nil {
		return nil, fmt.Errorf("config: decode device-replay: %w", err)
	}
	if err := v.Unmarshal(&cfg.Cassandra, decode); err != nil {
		return nil, fmt.Errorf("config: decode cassandra: %w", err)
	}
	if err := v.Unmarshal(&cfg.Bootstrap, decode); err != nil {
		return nil, fmt.Errorf("config: decode bootstrap: %w", err)
	}
	if err := v.Unmarshal(&cfg.Identify, decode); err != nil {
		return nil, fmt.Errorf("config: decode identify: %w", err)
	}
	if err := v.Unmarshal(&cfg.Auth, decode); err != nil {
		return nil, fmt.Errorf("config: decode auth: %w", err)
	}
	if err := v.Unmarshal(&cfg.JWT, decode); err != nil {
		return nil, fmt.Errorf("config: decode jwt: %w", err)
	}

	// gRPC services use per-service env prefixes that don't fit cleanly into
	// mapstructure tags, so we read each block via the helper. Adding a
	// service = one extra line here.
	cfg.GRPC.UserPresence = loadGRPCService(v, "USER_PRESENCE_GRPC")
	cfg.GRPC.UserAccount = loadGRPCService(v, "USER_ACCOUNT_GRPC")
	cfg.GRPC.GroupChat = loadGRPCService(v, "GROUP_CHAT_GRPC")
	cfg.GRPC.Media = loadGRPCService(v, "MEDIA_GRPC")
	cfg.GRPC.UserDeviceCache = loadGRPCService(v, "USER_DEVICE_CACHE_GRPC")

	cfg.Kafka.Brokers = trimAll(cfg.Kafka.Brokers)
	cfg.SocketIO.CORSAllowedOrigins = trimAll(cfg.SocketIO.CORSAllowedOrigins)
	cfg.Cassandra.Hosts = trimAll(cfg.Cassandra.Hosts)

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

// AppCfg, RedisCfg, KafkaCfg, SocketIOCfg are accessors used by Wire
// to bind sub-configs without forcing every adapter to depend on the
// whole Config struct.
func AppCfg(c *Config) AppConfig                   { return c.App }
func RedisCfg(c *Config) RedisConfig               { return c.Redis }
func KafkaCfg(c *Config) KafkaConfig               { return c.Kafka }
func SocketIOCfg(c *Config) SocketIOConfig         { return c.SocketIO }
func GRPCCfg(c *Config) GRPCConfig                 { return c.GRPC }
func AsyncRunnerCfg(c *Config) AsyncRunnerConfig   { return c.AsyncRunner }
func DeviceReplayCfg(c *Config) DeviceReplayConfig { return c.DeviceReplay }
func CassandraCfg(c *Config) CassandraConfig       { return c.Cassandra }
func BootstrapCfg(c *Config) BootstrapConfig       { return c.Bootstrap }
func IdentifyCfg(c *Config) IdentifyConfig         { return c.Identify }
func AuthCfg(c *Config) AuthConfig                 { return c.Auth }
func JWTCfg(c *Config) JWTConfig                   { return c.JWT }
