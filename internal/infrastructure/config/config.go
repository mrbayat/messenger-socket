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
	App                AppConfig
	Redis              RedisConfig
	Kafka              KafkaConfig
	NATS               NATSConfig
	SocketIO           SocketIOConfig
	GRPC               GRPCConfig
	AsyncRunner        AsyncRunnerConfig
	NotificationBuffer NotificationBufferConfig
	DeviceReplay       DeviceReplayConfig
	Bootstrap          BootstrapConfig
	Identify           IdentifyConfig
	Auth               AuthConfig
	JWT                JWTConfig
	RateLimit          RateLimitConfig
	Routing            RoutingConfig
	OTEL               OTELConfig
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
	if err := c.NATS.Validate(); err != nil {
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
	if err := c.NotificationBuffer.Validate(); err != nil {
		return err
	}
	if err := c.DeviceReplay.Validate(); err != nil {
		return err
	}
	if err := c.Routing.Validate(); err != nil {
		return err
	}
	if err := c.OTEL.Validate(); err != nil {
		return err
	}
	return nil
}

// envKeys lists every env var the app reads. Listing them explicitly gives
// us deterministic Viper bindings independent of struct-tag traversal.
var envKeys = []string{
	"APP_NAME", "APP_ENV", "APP_PORT",
	"OTEL_SERVICE_NAME", "OTEL_SERVICE_NAMESPACE", "OTEL_SERVICE_VERSION",
	"OTEL_DEPLOYMENT_ENVIRONMENT",
	"OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_INSECURE",
	"OTEL_EXPORTER_OTLP_HEADERS",
	"OTEL_TRACES_SAMPLER_ARG",
	"OTEL_METRIC_EXPORT_INTERVAL", "OTEL_EXPORT_TIMEOUT",
	"REDIS_ADDR", "REDIS_PASSWORD", "REDIS_DB",
	"REDIS_POOL_SIZE", "REDIS_MIN_IDLE_CONNS",
	"KAFKA_BROKERS", "KAFKA_CLIENT_ID", "KAFKA_CONSUMER_GROUP",
	"KAFKA_SASL_ENABLED", "KAFKA_SASL_MECHANISM",
	"KAFKA_SASL_USERNAME", "KAFKA_SASL_PASSWORD",
	"KAFKA_TLS_ENABLED", "KAFKA_TLS_INSECURE_SKIP_VERIFY",
	"NATS_URL", "NATS_CLIENT_NAME",
	"NATS_USER", "NATS_PASSWORD", "NATS_TOKEN",
	"NATS_CONNECT_TIMEOUT_SEC", "NATS_RECONNECT_WAIT_SEC",
	"NATS_MAX_RECONNECTS", "NATS_PING_INTERVAL_SEC",
	"NATS_SUBJECT_DEVICE_HEARTBEAT", "NATS_SUBJECT_DEVICE_ONLINE",
	"NATS_SUBJECT_DEVICE_OFFLINE", "NATS_SUBJECT_USER_PRESENCE",
	"NATS_MEDIA_EVENT_SUBJECT",
	"NATS_CONSUMER_QUEUE_GROUP",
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

	"DEVICE_EVENT_STORE_GRPC_HOST", "DEVICE_EVENT_STORE_GRPC_PORT",
	"DEVICE_EVENT_STORE_GRPC_API_KEY", "DEVICE_EVENT_STORE_GRPC_TIMEOUT",
	"DEVICE_EVENT_STORE_GRPC_KEEPALIVE_TIME", "DEVICE_EVENT_STORE_GRPC_KEEPALIVE_TIMEOUT",
	"DEVICE_EVENT_STORE_GRPC_KEEPALIVE_PERMIT_WITHOUT_STREAM",
	"DEVICE_EVENT_STORE_GRPC_INSECURE",

	"MESSAGE_STATE_GRPC_HOST", "MESSAGE_STATE_GRPC_PORT",
	"MESSAGE_STATE_GRPC_API_KEY", "MESSAGE_STATE_GRPC_TIMEOUT",
	"MESSAGE_STATE_GRPC_KEEPALIVE_TIME", "MESSAGE_STATE_GRPC_KEEPALIVE_TIMEOUT",
	"MESSAGE_STATE_GRPC_KEEPALIVE_PERMIT_WITHOUT_STREAM",
	"MESSAGE_STATE_GRPC_INSECURE",

	"GROUP_GRPC_HOST", "GROUP_GRPC_PORT",
	"GROUP_GRPC_API_KEY", "GROUP_GRPC_TIMEOUT",
	"GROUP_GRPC_KEEPALIVE_TIME", "GROUP_GRPC_KEEPALIVE_TIMEOUT",
	"GROUP_GRPC_KEEPALIVE_PERMIT_WITHOUT_STREAM",
	"GROUP_GRPC_INSECURE",

	"ASYNC_RUNNER_TASK_TIMEOUT", "ASYNC_RUNNER_SHUTDOWN_GRACE",
	"ASYNC_RUNNER_WORKERS", "ASYNC_RUNNER_QUEUE_SIZE",
	"NOTIFICATION_BUFFER_SIZE", "NOTIFICATION_BUFFER_FLUSH_INTERVAL",
	"NOTIFICATION_BUFFER_SHUTDOWN_TIMEOUT",
	"DEVICE_REPLAY_BATCH_SIZE",
	"BOOTSTRAP_SCOPE_LAST_MESSAGE_COUNT",
	"CHATS_BATCH_SIZE",
	"BOOTSTRAP_ESTIMATED_SECONDS_PER_BATCH",
	"BOOTSTRAP_ESTIMATED_DURATION_MAX",
	"BOOTSTRAP_TIMEOUT",
	"IDENTIFY_HEARTBEAT_INTERVAL_MS",
	"IDENTIFY_INITIAL_DELAY_MS",
	"IDENTIFY_MAX_DELAY_MS",
	"IDENTIFY_BACKOFF_MULTIPLIER",
	"IDENTIFY_JITTER_PERCENTAGE",
	"IDENTIFY_MAX_ATTEMPTS",
	"IDENTIFY_CONTACTS_MAX_PHONE_NUMBERS",
	"ACCESS_TOKEN_EXPIRY_GRACE_PERIOD",
	"JWT_MOBILE_ACCESS_SECRET",
	"RATELIMIT_ENABLED", "RATELIMIT_LEASE_BATCH", "RATELIMIT_LEASE_TTL",
	"RATELIMIT_L2_TIMEOUT", "RATELIMIT_KEY_TTL", "RATELIMIT_L1_MAX_KEYS",
	"RATELIMIT_L1_SWEEP_INTERVAL", "RATELIMIT_IP_MULTIPLIER",
	"RATELIMIT_USER_ID_HEADER", "RATELIMIT_REAL_IP_HEADER",
	"RATELIMIT_REJECT_ON_MISSING_USER",
	"RATELIMIT_DENY_LOG_SAMPLE_N", "RATELIMIT_FAIL_OPEN_LOG_SAMPLE_N",
	"RATELIMIT_SEND_CAPACITY", "RATELIMIT_SEND_REFILL_PER_SEC",
	"RATELIMIT_MUTATE_CAPACITY", "RATELIMIT_MUTATE_REFILL_PER_SEC",
	"RATELIMIT_SIGNAL_CAPACITY", "RATELIMIT_SIGNAL_REFILL_PER_SEC",
	"RATELIMIT_READ_CAPACITY", "RATELIMIT_READ_REFILL_PER_SEC",
	"RATELIMIT_ROOM_CAPACITY", "RATELIMIT_ROOM_REFILL_PER_SEC",
	"RATELIMIT_AUTH_CAPACITY", "RATELIMIT_AUTH_REFILL_PER_SEC",
	"RATELIMIT_BOOTSTRAP_CAPACITY", "RATELIMIT_BOOTSTRAP_REFILL_PER_SEC",
	"RATELIMIT_BOOTSTRAP_TRANSFER_CAPACITY", "RATELIMIT_BOOTSTRAP_TRANSFER_REFILL_PER_SEC",
	"RATELIMIT_CALL_INIT_CAPACITY", "RATELIMIT_CALL_INIT_REFILL_PER_SEC",
	"RATELIMIT_CALL_SIGNAL_CAPACITY", "RATELIMIT_CALL_SIGNAL_REFILL_PER_SEC",
	"RATELIMIT_DEFAULT_CAPACITY", "RATELIMIT_DEFAULT_REFILL_PER_SEC",
	"ROUTING_NODE_ID",
	"ROUTING_INBOX_SHARDS", "ROUTING_INBOX_QUEUE_SIZE",
	"ROUTING_LEASE_TTL", "ROUTING_LEASE_RENEW",
	"ROUTING_REAP_GRACE", "ROUTING_REAP_SCAN", "ROUTING_REAP_LOCK_TTL",
	"ROUTING_CONN_TTL", "ROUTING_CONN_REFRESH_WINDOW",
	"ROUTING_EXPECTED_CLIENT_HEARTBEAT", "ROUTING_MIN_TTL_FACTOR",
	"ROUTING_RESOLVE_CACHE_TTL", "ROUTING_RESOLVE_CACHE_MAX",
	"ROUTING_DEDUP_TTL", "ROUTING_DEDUP_MAX",
}

// loadGRPCService reads one gRPC service block from v using the given
// env prefix (e.g. "USER_PRESENCE_GRPC"). Adding a new service is a
// single call in Load() — no schema change in this file.
func loadGRPCService(v *viper.Viper, prefix string, gr RetryPolicyConfig, gb BreakerPolicyConfig) GRPCServiceConfig {
	retry, breaker := loadResilience(v, prefix, gr, gb)
	return GRPCServiceConfig{
		Host:                         v.GetString(prefix + "_HOST"),
		Port:                         v.GetInt(prefix + "_PORT"),
		APIKey:                       v.GetString(prefix + "_API_KEY"),
		Timeout:                      v.GetDuration(prefix + "_TIMEOUT"),
		KeepaliveTime:                v.GetDuration(prefix + "_KEEPALIVE_TIME"),
		KeepaliveTimeout:             v.GetDuration(prefix + "_KEEPALIVE_TIMEOUT"),
		KeepalivePermitWithoutStream: v.GetBool(prefix + "_KEEPALIVE_PERMIT_WITHOUT_STREAM"),
		Insecure:                     v.GetBool(prefix + "_INSECURE"),
		Retry:                        retry,
		Breaker:                      breaker,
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
	// gRPC resilience keys (global GRPC_RESILIENCE_* + per-service
	// overrides) are generated rather than listed in envKeys — see
	// resilienceEnvKeys. Binding them lets AutomaticEnv + IsSet see the
	// per-service override keys for the inherit-from-global fallback.
	for _, k := range resilienceEnvKeys() {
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
	// gRPC resilience (retry + circuit breaker) process-wide defaults.
	// Per-service <PREFIX>_RESILIENCE_* overrides intentionally have no
	// default so an unset override inherits the value set here.
	setResilienceDefaults(v)
	v.SetDefault("DEVICE_REPLAY_BATCH_SIZE", 100)
	// Bootstrap sync-scope last-message-count default — 30 when the
	// env var is unset (see BootstrapConfig.LastMessageCount).
	v.SetDefault("BOOTSTRAP_SCOPE_LAST_MESSAGE_COUNT", 30)
	// Chats-per-batch default — 5 when the env var is unset (see
	// BootstrapConfig.ChatsBatchSize). Drives totalBatches on accept.
	v.SetDefault("CHATS_BATCH_SIZE", 5)
	// Advisory seconds-per-batch for the web accepted frame's
	// estimatedDuration (see BootstrapConfig.EstimatedSecondsPerBatch).
	v.SetDefault("BOOTSTRAP_ESTIMATED_SECONDS_PER_BATCH", 1.2)
	v.SetDefault("BOOTSTRAP_ESTIMATED_DURATION_MAX", 10)
	v.SetDefault("BOOTSTRAP_TIMEOUT", 5)
	// IDENTIFY_ACK config defaults (see IdentifyConfig). Base heartbeat
	// + the client's reconnect backoff policy. MaxAttempts default 0 =
	// unlimited.
	v.SetDefault("IDENTIFY_HEARTBEAT_INTERVAL_MS", 30000)
	v.SetDefault("IDENTIFY_INITIAL_DELAY_MS", 1000)
	v.SetDefault("IDENTIFY_MAX_DELAY_MS", 30000)
	v.SetDefault("IDENTIFY_BACKOFF_MULTIPLIER", 2)
	v.SetDefault("IDENTIFY_JITTER_PERCENTAGE", 20)
	v.SetDefault("IDENTIFY_MAX_ATTEMPTS", 0)
	v.SetDefault("IDENTIFY_CONTACTS_MAX_PHONE_NUMBERS", 300)
	// Per-event access-token expiry grace window (see AuthConfig).
	// Default 2m when the env var is unset. Parsed as a Go duration by
	// the StringToTimeDurationHookFunc decode hook below.
	v.SetDefault("ACCESS_TOKEN_EXPIRY_GRACE_PERIOD", "3m")
	// Per-event rate limiter defaults (see RateLimitConfig). Chat-tuned:
	// SEND burst 10 / ~5·s⁻¹; MUTATE burst 5 / ~1·s⁻¹; IP safety-net ×3.
	v.SetDefault("RATELIMIT_ENABLED", true)
	v.SetDefault("RATELIMIT_LEASE_BATCH", 8)
	v.SetDefault("RATELIMIT_LEASE_TTL", "1s")
	v.SetDefault("RATELIMIT_L2_TIMEOUT", "50ms")
	v.SetDefault("RATELIMIT_KEY_TTL", "10m")
	v.SetDefault("RATELIMIT_L1_MAX_KEYS", 1_000_000)
	v.SetDefault("RATELIMIT_L1_SWEEP_INTERVAL", "30s")
	v.SetDefault("RATELIMIT_IP_MULTIPLIER", 3)
	v.SetDefault("RATELIMIT_USER_ID_HEADER", "X-User-Id")
	v.SetDefault("RATELIMIT_REAL_IP_HEADER", "X-Real-Ip")
	v.SetDefault("RATELIMIT_REJECT_ON_MISSING_USER", true)
	v.SetDefault("RATELIMIT_DENY_LOG_SAMPLE_N", 100)
	v.SetDefault("RATELIMIT_FAIL_OPEN_LOG_SAMPLE_N", 20)
	v.SetDefault("RATELIMIT_SEND_CAPACITY", 10)
	v.SetDefault("RATELIMIT_SEND_REFILL_PER_SEC", 5)
	v.SetDefault("RATELIMIT_MUTATE_CAPACITY", 5)
	v.SetDefault("RATELIMIT_MUTATE_REFILL_PER_SEC", 1)
	v.SetDefault("RATELIMIT_SIGNAL_CAPACITY", 30)
	v.SetDefault("RATELIMIT_SIGNAL_REFILL_PER_SEC", 20)
	v.SetDefault("RATELIMIT_READ_CAPACITY", 5)
	v.SetDefault("RATELIMIT_READ_REFILL_PER_SEC", 1)
	v.SetDefault("RATELIMIT_ROOM_CAPACITY", 10)
	v.SetDefault("RATELIMIT_ROOM_REFILL_PER_SEC", 2)
	v.SetDefault("RATELIMIT_AUTH_CAPACITY", 5)
	v.SetDefault("RATELIMIT_AUTH_REFILL_PER_SEC", 0.5)
	v.SetDefault("RATELIMIT_BOOTSTRAP_CAPACITY", 30)
	v.SetDefault("RATELIMIT_BOOTSTRAP_REFILL_PER_SEC", 5)
	v.SetDefault("RATELIMIT_BOOTSTRAP_TRANSFER_CAPACITY", 200)
	v.SetDefault("RATELIMIT_BOOTSTRAP_TRANSFER_REFILL_PER_SEC", 50)
	v.SetDefault("RATELIMIT_CALL_INIT_CAPACITY", 5)
	v.SetDefault("RATELIMIT_CALL_INIT_REFILL_PER_SEC", 1)
	v.SetDefault("RATELIMIT_CALL_SIGNAL_CAPACITY", 30)
	v.SetDefault("RATELIMIT_CALL_SIGNAL_REFILL_PER_SEC", 10)
	v.SetDefault("RATELIMIT_DEFAULT_CAPACITY", 0)
	v.SetDefault("RATELIMIT_DEFAULT_REFILL_PER_SEC", 0)

	// NATS defaults — URL and ClientName remain required (no default).
	// MaxReconnects -1 = infinite reconnects (nats.go convention).
	v.SetDefault("NATS_CLIENT_NAME", "socket-gateway")
	v.SetDefault("NATS_CONNECT_TIMEOUT_SEC", 10)
	v.SetDefault("NATS_RECONNECT_WAIT_SEC", 2)
	v.SetDefault("NATS_MAX_RECONNECTS", -1)
	v.SetDefault("NATS_PING_INTERVAL_SEC", 20)
	v.SetDefault("NATS_SUBJECT_DEVICE_HEARTBEAT", "presence.device.heartbeat")
	v.SetDefault("NATS_SUBJECT_DEVICE_ONLINE", "presence.device.online")
	v.SetDefault("NATS_SUBJECT_DEVICE_OFFLINE", "presence.device.offline")
	v.SetDefault("NATS_SUBJECT_USER_PRESENCE", "presence.user")
	v.SetDefault("NATS_MEDIA_EVENT_SUBJECT", "media.events.>")
	v.SetDefault("NATS_CONSUMER_QUEUE_GROUP", "socket-gateway")

	// Directed-routing defaults — see DefaultRoutingConfig() for sources
	// (design / review-round-2 / Phase 5 fixture). Env overrides win.
	setRoutingDefaults(v)

	// OpenTelemetry defaults (read via Viper so .env values are visible
	// even when they are not exported into the process environment).
	v.SetDefault("OTEL_SERVICE_NAME", "websocket-gateway")
	v.SetDefault("OTEL_SERVICE_NAMESPACE", "messaging")
	v.SetDefault("OTEL_SERVICE_VERSION", "0.0.0")
	v.SetDefault("OTEL_DEPLOYMENT_ENVIRONMENT", "dev")
	v.SetDefault("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317")
	v.SetDefault("OTEL_EXPORTER_OTLP_INSECURE", true)
	v.SetDefault("OTEL_TRACES_SAMPLER_ARG", 1.0)

	// Notification batch buffer defaults (see NotificationBufferConfig).
	v.SetDefault("NOTIFICATION_BUFFER_SIZE", 100)
	v.SetDefault("NOTIFICATION_BUFFER_FLUSH_INTERVAL", 200)
	v.SetDefault("NOTIFICATION_BUFFER_SHUTDOWN_TIMEOUT", 5)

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
	if err := v.Unmarshal(&cfg.NATS, decode); err != nil {
		return nil, fmt.Errorf("config: decode nats: %w", err)
	}
	if err := v.Unmarshal(&cfg.SocketIO, decode); err != nil {
		return nil, fmt.Errorf("config: decode socketio: %w", err)
	}
	if err := v.Unmarshal(&cfg.AsyncRunner, decode); err != nil {
		return nil, fmt.Errorf("config: decode async-runner: %w", err)
	}
	if err := v.Unmarshal(&cfg.NotificationBuffer, decode); err != nil {
		return nil, fmt.Errorf("config: decode notification-buffer: %w", err)
	}
	if err := v.Unmarshal(&cfg.DeviceReplay, decode); err != nil {
		return nil, fmt.Errorf("config: decode device-replay: %w", err)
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
	if err := v.Unmarshal(&cfg.RateLimit, decode); err != nil {
		return nil, fmt.Errorf("config: decode ratelimit: %w", err)
	}
	if err := v.Unmarshal(&cfg.Routing, decode); err != nil {
		return nil, fmt.Errorf("config: decode routing: %w", err)
	}
	if err := v.Unmarshal(&cfg.OTEL, decode); err != nil {
		return nil, fmt.Errorf("config: decode otel: %w", err)
	}

	// gRPC services use per-service env prefixes that don't fit cleanly into
	// mapstructure tags, so we read each block via the helper. Adding a
	// service = one extra line here.
	globalRetry, globalBreaker := loadGlobalResilience(v)
	cfg.GRPC.UserPresence = loadGRPCService(v, "USER_PRESENCE_GRPC", globalRetry, globalBreaker)
	cfg.GRPC.UserAccount = loadGRPCService(v, "USER_ACCOUNT_GRPC", globalRetry, globalBreaker)
	cfg.GRPC.Media = loadGRPCService(v, "MEDIA_GRPC", globalRetry, globalBreaker)
	cfg.GRPC.UserDeviceCache = loadGRPCService(v, "USER_DEVICE_CACHE_GRPC", globalRetry, globalBreaker)
	cfg.GRPC.DeviceEventStore = loadGRPCService(v, "DEVICE_EVENT_STORE_GRPC", globalRetry, globalBreaker)
	cfg.GRPC.MessageState = loadGRPCService(v, "MESSAGE_STATE_GRPC", globalRetry, globalBreaker)
	cfg.GRPC.Group = loadGRPCService(v, "GROUP_GRPC", globalRetry, globalBreaker)

	cfg.Kafka.Brokers = trimAll(cfg.Kafka.Brokers)
	cfg.NATS.URL = trimAll(cfg.NATS.URL)
	cfg.SocketIO.CORSAllowedOrigins = trimAll(cfg.SocketIO.CORSAllowedOrigins)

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
func AppCfg(c *Config) AppConfig                 { return c.App }
func RedisCfg(c *Config) RedisConfig             { return c.Redis }
func KafkaCfg(c *Config) KafkaConfig             { return c.Kafka }
func NatsCfg(c *Config) NATSConfig               { return c.NATS }
func SocketIOCfg(c *Config) SocketIOConfig       { return c.SocketIO }
func GRPCCfg(c *Config) GRPCConfig               { return c.GRPC }
func AsyncRunnerCfg(c *Config) AsyncRunnerConfig { return c.AsyncRunner }
func NotificationBufferCfg(c *Config) NotificationBufferConfig {
	return c.NotificationBuffer
}
func DeviceReplayCfg(c *Config) DeviceReplayConfig { return c.DeviceReplay }
func BootstrapCfg(c *Config) BootstrapConfig       { return c.Bootstrap }
func IdentifyCfg(c *Config) IdentifyConfig         { return c.Identify }
func AuthCfg(c *Config) AuthConfig                 { return c.Auth }
func JWTCfg(c *Config) JWTConfig                   { return c.JWT }
func RateLimitCfg(c *Config) RateLimitConfig       { return c.RateLimit }
func RoutingCfg(c *Config) RoutingConfig           { return c.Routing }
func OTELCfg(c *Config) OTELConfig                 { return c.OTEL }
