package config

import (
	"fmt"
	"strconv"
	"strings"
)

// Config is the process configuration: YAML tuning + Vault secrets.
type Config struct {
	Server         ServerConfig         `yaml:"server"`
	Identity       IdentityConfig       `yaml:"identity"`
	Otel           OtelConfig           `yaml:"otel"`
	Redis          RedisConfig          `yaml:"redis"`
	Kafka          KafkaConfig          `yaml:"kafka"`
	NATS           NATSConfig           `yaml:"nats"`
	SocketIO       SocketIOConfig       `yaml:"socketio"`
	GRPC           GRPCConfig           `yaml:"grpc"`
	Async          AsyncConfig          `yaml:"async_runner"`
	Notify         NotifyConfig         `yaml:"notification_buffer"`
	Replay         ReplayConfig         `yaml:"device_replay"`
	GroupMessaging GroupMessagingConfig `yaml:"group_messaging"`
	Bootstrap      BootstrapConfig      `yaml:"bootstrap"`
	Identify       IdentifyAckConfig    `yaml:"identify"`
	Auth           AuthConfig           `yaml:"auth"`
	RateLimit      RateLimitConfig      `yaml:"ratelimit"`
	Routing        RoutingConfig        `yaml:"routing"`

	Secrets  Secrets `yaml:"-"`
	YAMLPath string  `yaml:"-"`
}

type ServerConfig struct {
	InternalPort int    `yaml:"internal_port"`
	RunMode      string `yaml:"run_mode"`
}

type IdentityConfig struct {
	ServiceName string `yaml:"service_name"`
	Environment string `yaml:"environment"`
}

type OtelConfig struct {
	ServiceName           string  `yaml:"service_name"`
	Namespace             string  `yaml:"namespace"`
	DeploymentEnvironment string  `yaml:"deployment_environment"`
	OTLPInsecure          bool    `yaml:"otlp_insecure"`
	TracesSamplerArg      float64 `yaml:"traces_sampler_arg"`
}

type RedisConfig struct {
	PoolSize     int                 `yaml:"pool_size"`
	MinIdleConns int                 `yaml:"min_idle_conns"`
	Timeouts     RedisTimeoutsConfig `yaml:"timeouts"`
	TTL          RedisTTLConfig      `yaml:"ttl"`
}

// RedisTimeoutsConfig bounds every command of the shared cache client and
// the ratelimit client. A caller's ctx deadline, when shorter, wins.
type RedisTimeoutsConfig struct {
	Dial  Duration `yaml:"dial"`
	Read  Duration `yaml:"read"`
	Write Duration `yaml:"write"`
	// Pool is how long a command waits for a free connection.
	Pool Duration `yaml:"pool"`
}

// RedisTTLConfig is the lifetime of every Redis key this process writes.
// Routing lease/conn/reap_lock and ratelimit.key_ttl stay in those sections.
type RedisTTLConfig struct {
	AdminOnlineDevice   Duration `yaml:"admin_online_device"`
	PresenceSubscribers Duration `yaml:"presence_subscribers"`
	CallRoom            Duration `yaml:"call_room"`
	CallMembers         Duration `yaml:"call_members"`
	BootstrapSession    Duration `yaml:"bootstrap_session"`
	BootstrapBatch      Duration `yaml:"bootstrap_batch"`
	DirectMessageID     Duration `yaml:"direct_message_id"`
}

type KafkaConfig struct {
	ClientID              string `yaml:"client_id"`
	ConsumerGroup         string `yaml:"consumer_group"`
	SASLEnabled           bool   `yaml:"sasl_enabled"`
	SASLMechanism         string `yaml:"sasl_mechanism"`
	TLSEnabled            bool   `yaml:"tls_enabled"`
	TLSInsecureSkipVerify bool   `yaml:"tls_insecure_skip_verify"`
}

type NATSConfig struct {
	ClientName             string   `yaml:"client_name"`
	ConnectTimeout         Duration `yaml:"connect_timeout"`
	ReconnectWait          Duration `yaml:"reconnect_wait"`
	MaxReconnects          int      `yaml:"max_reconnects"`
	PingInterval           Duration `yaml:"ping_interval"`
	ConsumerQueueGroup     string   `yaml:"consumer_queue_group"`
	DeviceHeartbeatSubject string   `yaml:"device_heartbeat_subject"`
	DeviceOnlineSubject    string   `yaml:"device_online_subject"`
	DeviceOfflineSubject   string   `yaml:"device_offline_subject"`
	UserPresenceSubject    string   `yaml:"user_presence_subject"`
	MediaEventSubject      string   `yaml:"media_event_subject"`
}

type SocketIOConfig struct {
	Path                 string   `yaml:"path"`
	PingInterval         Duration `yaml:"ping_interval"`
	PingTimeout          Duration `yaml:"ping_timeout"`
	MaxHTTPBufferSize    int64    `yaml:"max_http_buffer_size"`
	WebSocketOnly        bool     `yaml:"websocket_only"`
	CORSAllowedOrigins   []string `yaml:"cors_allowed_origins"`
	CORSAllowCredentials bool     `yaml:"cors_allow_credentials"`
	AdapterChannelPrefix string   `yaml:"adapter_channel_prefix"`

	Lanes SocketLanesConfig `yaml:"lanes"`
}

// SocketLanesConfig configures the ordered per-socket event lanes.
type SocketLanesConfig struct {
	// Enabled defaults to true when omitted; false restores the library's
	// original unordered dispatch.
	Enabled                 *bool          `yaml:"enabled"`
	QueueCapacity           int            `yaml:"queue_capacity"`
	QueueCapacityOverrides  map[string]int `yaml:"queue_capacity_overrides"`
	EventTimeout            Duration       `yaml:"event_timeout"`
	OverflowDisconnectAfter int            `yaml:"overflow_disconnect_after"`
	// OnAbandonLimit is "reject" (default when omitted) or "close".
	OnAbandonLimit string `yaml:"on_abandon_limit"`
	// MaxPauseMultiplier × event_timeout bounds a reject pause; 0 means 3.
	MaxPauseMultiplier int `yaml:"max_pause_multiplier"`
}

// IsEnabled reports whether lanes are on (nil means on).
func (c SocketLanesConfig) IsEnabled() bool { return c.Enabled == nil || *c.Enabled }

type GRPCConfig struct {
	Resilience       GRPCResilienceConfig `yaml:"resilience"`
	UserPresence     GRPCServiceConfig    `yaml:"user_presence"`
	UserAccount      GRPCServiceConfig    `yaml:"user_account"`
	Media            GRPCServiceConfig    `yaml:"media"`
	UserDeviceCache  GRPCServiceConfig    `yaml:"user_device_cache"`
	DeviceEventStore GRPCServiceConfig    `yaml:"device_event_store"`
	MessageState     GRPCServiceConfig    `yaml:"message_state"`
	Group            GRPCServiceConfig    `yaml:"group"`
	GroupMessaging   GRPCServiceConfig    `yaml:"group_messaging"`
}

type GRPCResilienceConfig struct {
	Retry   GRPCRetryConfig   `yaml:"retry"`
	Breaker GRPCBreakerConfig `yaml:"breaker"`
}

type GRPCRetryConfig struct {
	Enabled           bool     `yaml:"enabled"`
	MaxAttempts       int      `yaml:"max_attempts"`
	InitialBackoff    Duration `yaml:"initial_backoff"`
	MaxBackoff        Duration `yaml:"max_backoff"`
	BackoffMultiplier float64  `yaml:"backoff_multiplier"`
	Jitter            string   `yaml:"jitter"`
	PerAttemptTimeout Duration `yaml:"per_attempt_timeout"`
	RetryableCodes    []string `yaml:"retryable_codes"`
}

type GRPCBreakerConfig struct {
	Enabled             bool     `yaml:"enabled"`
	FailureThreshold    int      `yaml:"failure_threshold"`
	SuccessThreshold    int      `yaml:"success_threshold"`
	OpenTimeout         Duration `yaml:"open_timeout"`
	HalfOpenMaxRequests int      `yaml:"half_open_max_requests"`
	RequestTimeout      Duration `yaml:"request_timeout"`
	TripCodes           []string `yaml:"trip_codes"`
}

type GRPCServiceConfig struct {
	Host                         string   `yaml:"host"`
	Port                         int      `yaml:"port"`
	Timeout                      Duration `yaml:"timeout"`
	KeepaliveTime                Duration `yaml:"keepalive_time"`
	KeepaliveTimeout             Duration `yaml:"keepalive_timeout"`
	KeepalivePermitWithoutStream bool     `yaml:"keepalive_permit_without_stream"`
	Insecure                     bool     `yaml:"insecure"`
}

type AsyncConfig struct {
	TaskTimeout   Duration `yaml:"task_timeout"`
	ShutdownGrace Duration `yaml:"shutdown_grace"`
	Workers       int      `yaml:"workers"`
	QueueSize     int      `yaml:"queue_size"`
}

type NotifyConfig struct {
	Size            int      `yaml:"size"`
	FlushInterval   Duration `yaml:"flush_interval"`
	ShutdownTimeout Duration `yaml:"shutdown_timeout"`
}

type ReplayConfig struct {
	BatchSize int `yaml:"batch_size"`
}

// GroupMessagingConfig is app-level group-messaging policy (not the
// grpc.group_messaging dial block). Caps must stay at or below GMS.
type GroupMessagingConfig struct {
	// MaxSyncGroups is the max distinct groups per group:sync request.
	MaxSyncGroups int `yaml:"max_sync_groups"`
	// SyncStreamTimeout bounds one SyncGroups gRPC server stream
	// (independent of grpc.group_messaging.timeout).
	SyncStreamTimeout Duration `yaml:"sync_stream_timeout"`
	// MaxConcurrentSyncsPerSocket caps simultaneous group:sync streams
	// per socket.
	MaxConcurrentSyncsPerSocket int `yaml:"max_concurrent_syncs_per_socket"`
}

type BootstrapConfig struct {
	LastMessageCount         int     `yaml:"last_message_count"`
	ChatsBatchSize           int     `yaml:"chats_batch_size"`
	EstimatedSecondsPerBatch float64 `yaml:"estimated_seconds_per_batch"`
	EstimatedDurationMax     float64 `yaml:"estimated_duration_max"`
	TimeoutSeconds           int     `yaml:"timeout_seconds"`
}

type IdentifyAckConfig struct {
	HeartbeatIntervalMs     int     `yaml:"heartbeat_interval_ms"`
	InitialDelayMs          int     `yaml:"initial_delay_ms"`
	MaxDelayMs              int     `yaml:"max_delay_ms"`
	BackoffMultiplier       float64 `yaml:"backoff_multiplier"`
	JitterPercentage        int     `yaml:"jitter_percentage"`
	MaxAttempts             int     `yaml:"max_attempts"`
	ContactsMaxPhoneNumbers int     `yaml:"contacts_max_phone_numbers"`

	DirectMessageEditWindowMinutes int `yaml:"direct_message_edit_window_minutes"`
	GroupMessageInfoWindowDays     int `yaml:"group_message_info_window_days"`
	FileRetentionDays              int `yaml:"file_retention_days"`

	CallIncomingMissedAfterSeconds int `yaml:"call_incoming_missed_after_seconds"`
}

type AuthConfig struct {
	AccessTokenExpiryGracePeriod Duration `yaml:"access_token_expiry_grace_period"`
}

type RateLimitConfig struct {
	Enabled                       bool     `yaml:"enabled"`
	LeaseBatch                    int      `yaml:"lease_batch"`
	LeaseTTL                      Duration `yaml:"lease_ttl"`
	L2Timeout                     Duration `yaml:"l2_timeout"`
	KeyTTL                        Duration `yaml:"key_ttl"`
	L1MaxKeys                     int      `yaml:"l1_max_keys"`
	L1SweepInterval               Duration `yaml:"l1_sweep_interval"`
	IPMultiplier                  float64  `yaml:"ip_multiplier"`
	UserIDHeader                  string   `yaml:"user_id_header"`
	RealIPHeader                  string   `yaml:"real_ip_header"`
	RejectOnMissingUser           bool     `yaml:"reject_on_missing_user"`
	DenyLogSampleN                uint64   `yaml:"deny_log_sample_n"`
	FailOpenLogSampleN            uint64   `yaml:"fail_open_log_sample_n"`
	SendCapacity                  float64  `yaml:"send_capacity"`
	SendRefillPerSec              float64  `yaml:"send_refill_per_sec"`
	MutateCapacity                float64  `yaml:"mutate_capacity"`
	MutateRefillPerSec            float64  `yaml:"mutate_refill_per_sec"`
	SignalCapacity                float64  `yaml:"signal_capacity"`
	SignalRefillPerSec            float64  `yaml:"signal_refill_per_sec"`
	ReadCapacity                  float64  `yaml:"read_capacity"`
	ReadRefillPerSec              float64  `yaml:"read_refill_per_sec"`
	RoomCapacity                  float64  `yaml:"room_capacity"`
	RoomRefillPerSec              float64  `yaml:"room_refill_per_sec"`
	AuthCapacity                  float64  `yaml:"auth_capacity"`
	AuthRefillPerSec              float64  `yaml:"auth_refill_per_sec"`
	BootstrapCapacity             float64  `yaml:"bootstrap_capacity"`
	BootstrapRefillPerSec         float64  `yaml:"bootstrap_refill_per_sec"`
	BootstrapTransferCapacity     float64  `yaml:"bootstrap_transfer_capacity"`
	BootstrapTransferRefillPerSec float64  `yaml:"bootstrap_transfer_refill_per_sec"`
	CallInitCapacity              float64  `yaml:"call_init_capacity"`
	CallInitRefillPerSec          float64  `yaml:"call_init_refill_per_sec"`
	CallSignalCapacity            float64  `yaml:"call_signal_capacity"`
	CallSignalRefillPerSec        float64  `yaml:"call_signal_refill_per_sec"`
	GroupSyncCapacity             float64  `yaml:"group_sync_capacity"`
	GroupSyncRefillPerSec         float64  `yaml:"group_sync_refill_per_sec"`
	DefaultCapacity               float64  `yaml:"default_capacity"`
	DefaultRefillPerSec           float64  `yaml:"default_refill_per_sec"`
}

type RoutingConfig struct {
	NodeID                  string   `yaml:"node_id"`
	InboxShards             int      `yaml:"inbox_shards"`
	InboxQueueSize          int      `yaml:"inbox_queue_size"`
	LeaseTTL                Duration `yaml:"lease_ttl"`
	LeaseRenew              Duration `yaml:"lease_renew"`
	ReapGrace               Duration `yaml:"reap_grace"`
	ReapScan                Duration `yaml:"reap_scan"`
	ReapLockTTL             Duration `yaml:"reap_lock_ttl"`
	ConnTTL                 Duration `yaml:"conn_ttl"`
	ConnRefreshWindow       Duration `yaml:"conn_refresh_window"`
	ExpectedClientHeartbeat Duration `yaml:"expected_client_heartbeat"`
	MinTTLFactor            int      `yaml:"min_ttl_factor"`
	ResolveCacheTTL         Duration `yaml:"resolve_cache_ttl"`
	ResolveCacheMax         int      `yaml:"resolve_cache_max"`
	DedupTTL                Duration `yaml:"dedup_ttl"`
	DedupMax                int      `yaml:"dedup_max"`
}

// RedisPort / RedisDB parse Vault strings. Errors include the field name.
func (s RedisSecrets) RedisPort() (int, error) {
	n, err := strconv.Atoi(strings.TrimSpace(s.Port))
	if err != nil {
		return 0, fmt.Errorf("REDIS_PORT: not an integer %q", s.Port)
	}
	if n < 1 || n > 65535 {
		return 0, fmt.Errorf("REDIS_PORT: must be in range 1..65535, got %d", n)
	}
	return n, nil
}

func (s RedisSecrets) RedisDB() (int, error) {
	n, err := strconv.Atoi(strings.TrimSpace(s.DB))
	if err != nil {
		return 0, fmt.Errorf("REDIS_DB: not an integer %q", s.DB)
	}
	if n < 0 {
		return 0, fmt.Errorf("REDIS_DB: must be >= 0, got %d", n)
	}
	return n, nil
}

func (s RedisSecrets) Addr() (string, error) {
	port, err := s.RedisPort()
	if err != nil {
		return "", err
	}
	host := strings.TrimSpace(s.Host)
	if host == "" {
		return "", fmt.Errorf("REDIS_HOST: empty")
	}
	return host + ":" + strconv.Itoa(port), nil
}

func splitCSV(s string) []string {
	out := make([]string, 0)
	for _, p := range strings.Split(s, ",") {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}
