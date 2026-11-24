package config

import (
	"fmt"
	"strings"
	"time"
)

// Validate collects every problem into one error (joined with \n).
func (c *Config) Validate(service, env string) error {
	var errs []string

	if c.Identity.ServiceName != service {
		errs = append(errs, fmt.Sprintf(
			"identity.service_name %q must equal CONFKIT_SERVICE %q",
			c.Identity.ServiceName, service,
		))
	}
	if c.Identity.Environment != env {
		errs = append(errs, fmt.Sprintf(
			"identity.environment %q must equal APP_ENV %q",
			c.Identity.Environment, env,
		))
	}
	if c.Otel.DeploymentEnvironment != env {
		errs = append(errs, fmt.Sprintf(
			"otel.deployment_environment %q must equal APP_ENV %q",
			c.Otel.DeploymentEnvironment, env,
		))
	}

	if c.Server.InternalPort < 1 || c.Server.InternalPort > 65535 {
		errs = append(errs, "server.internal_port must be in range 1..65535")
	}
	if strings.TrimSpace(c.Server.RunMode) == "" {
		errs = append(errs, "server.run_mode is required")
	}
	if strings.TrimSpace(c.Otel.ServiceName) == "" {
		errs = append(errs, "otel.service_name is required")
	}
	if c.Otel.TracesSamplerArg < 0 || c.Otel.TracesSamplerArg > 1 {
		errs = append(errs, "otel.traces_sampler_arg must be in range [0,1]")
	}

	if _, err := c.Secrets.Redis.Addr(); err != nil {
		errs = append(errs, err.Error())
	}
	if _, err := c.Secrets.Redis.RedisDB(); err != nil {
		errs = append(errs, err.Error())
	}
	if c.Redis.PoolSize <= 0 {
		errs = append(errs, "redis.pool_size must be > 0")
	}
	if c.Redis.MinIdleConns < 0 || c.Redis.MinIdleConns > c.Redis.PoolSize {
		errs = append(errs, "redis.min_idle_conns must be in range 0..pool_size")
	}
	for _, item := range []struct {
		name string
		d    Duration
	}{
		{"redis.timeouts.dial", c.Redis.Timeouts.Dial},
		{"redis.timeouts.read", c.Redis.Timeouts.Read},
		{"redis.timeouts.write", c.Redis.Timeouts.Write},
		{"redis.timeouts.pool", c.Redis.Timeouts.Pool},
		{"redis.ttl.admin_online_device", c.Redis.TTL.AdminOnlineDevice},
		{"redis.ttl.presence_subscribers", c.Redis.TTL.PresenceSubscribers},
		{"redis.ttl.call_room", c.Redis.TTL.CallRoom},
		{"redis.ttl.call_members", c.Redis.TTL.CallMembers},
		{"redis.ttl.bootstrap_session", c.Redis.TTL.BootstrapSession},
		{"redis.ttl.bootstrap_batch", c.Redis.TTL.BootstrapBatch},
		{"redis.ttl.direct_message_id", c.Redis.TTL.DirectMessageID},
	} {
		if item.d.Duration() <= 0 {
			errs = append(errs, item.name+" must be > 0")
		}
	}

	if len(splitCSV(c.Secrets.Kafka.Brokers)) == 0 {
		errs = append(errs, "KAFKA_BROKERS is empty")
	}
	if strings.TrimSpace(c.Kafka.ClientID) == "" {
		errs = append(errs, "kafka.client_id is required")
	}
	if strings.TrimSpace(c.Kafka.ConsumerGroup) == "" {
		errs = append(errs, "kafka.consumer_group is required")
	}
	if c.Kafka.SASLEnabled {
		switch strings.ToUpper(c.Kafka.SASLMechanism) {
		case "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512":
		default:
			errs = append(errs, "kafka.sasl_mechanism must be PLAIN, SCRAM-SHA-256, or SCRAM-SHA-512")
		}
		if strings.TrimSpace(c.Secrets.Kafka.Username) == "" {
			errs = append(errs, "KAFKA_USERNAME is empty")
		}
		if strings.TrimSpace(c.Secrets.Kafka.Password) == "" {
			errs = append(errs, "KAFKA_PASSWORD is empty")
		}
	}

	if len(splitCSV(c.Secrets.NATS.URL)) == 0 {
		errs = append(errs, "NATS_URL is empty")
	}
	if strings.TrimSpace(c.NATS.ClientName) == "" {
		errs = append(errs, "nats.client_name is required")
	}
	if c.NATS.ConnectTimeout.Duration() <= 0 {
		errs = append(errs, "nats.connect_timeout must be > 0")
	}
	if c.NATS.ReconnectWait.Duration() <= 0 {
		errs = append(errs, "nats.reconnect_wait must be > 0")
	}
	if c.NATS.MaxReconnects < -1 {
		errs = append(errs, "nats.max_reconnects must be >= -1")
	}
	if c.NATS.PingInterval.Duration() <= 0 {
		errs = append(errs, "nats.ping_interval must be > 0")
	}
	hasUser := strings.TrimSpace(c.Secrets.NATS.User) != ""
	hasPass := strings.TrimSpace(c.Secrets.NATS.Password) != ""
	if hasUser != hasPass {
		errs = append(errs, "NATS_USER and NATS_PASSWORD must both be set or both empty")
	}

	if c.SocketIO.Path == "" || !strings.HasPrefix(c.SocketIO.Path, "/") {
		errs = append(errs, "socketio.path must start with '/'")
	}
	if c.SocketIO.PingInterval.Duration() <= 0 {
		errs = append(errs, "socketio.ping_interval must be > 0")
	}
	if c.SocketIO.PingTimeout.Duration() <= 0 {
		errs = append(errs, "socketio.ping_timeout must be > 0")
	}
	if c.SocketIO.PingTimeout.Duration() >= c.SocketIO.PingInterval.Duration() {
		errs = append(errs, "socketio.ping_timeout must be < ping_interval")
	}
	if c.SocketIO.MaxHTTPBufferSize <= 0 {
		errs = append(errs, "socketio.max_http_buffer_size must be > 0")
	}
	if len(c.SocketIO.CORSAllowedOrigins) == 0 {
		errs = append(errs, "socketio.cors_allowed_origins is required")
	}
	if strings.TrimSpace(c.SocketIO.AdapterChannelPrefix) == "" {
		errs = append(errs, "socketio.adapter_channel_prefix is required")
	}
	if c.SocketIO.Lanes.QueueCapacity < 0 {
		errs = append(errs, "socketio.lanes.queue_capacity must be >= 0")
	}
	for lane, n := range c.SocketIO.Lanes.QueueCapacityOverrides {
		if n <= 0 {
			errs = append(errs, fmt.Sprintf("socketio.lanes.queue_capacity_overrides.%s must be > 0", lane))
		}
	}
	if c.SocketIO.Lanes.EventTimeout.Duration() < 0 {
		errs = append(errs, "socketio.lanes.event_timeout must be >= 0")
	}
	if c.SocketIO.Lanes.OverflowDisconnectAfter < 0 {
		errs = append(errs, "socketio.lanes.overflow_disconnect_after must be >= 0")
	}
	switch c.SocketIO.Lanes.OnAbandonLimit {
	case "", "reject", "close":
	default:
		errs = append(errs, fmt.Sprintf("socketio.lanes.on_abandon_limit must be reject or close, got %q", c.SocketIO.Lanes.OnAbandonLimit))
	}
	if c.SocketIO.Lanes.MaxPauseMultiplier < 0 {
		errs = append(errs, "socketio.lanes.max_pause_multiplier must be >= 0")
	}

	for _, svc := range []struct {
		name string
		cfg  GRPCServiceConfig
	}{
		{"grpc.user_presence", c.GRPC.UserPresence},
		{"grpc.user_account", c.GRPC.UserAccount},
		{"grpc.media", c.GRPC.Media},
		{"grpc.user_device_cache", c.GRPC.UserDeviceCache},
		{"grpc.device_event_store", c.GRPC.DeviceEventStore},
		{"grpc.message_state", c.GRPC.MessageState},
		{"grpc.group", c.GRPC.Group},
		{"grpc.group_messaging", c.GRPC.GroupMessaging},
	} {
		if strings.TrimSpace(svc.cfg.Host) == "" {
			errs = append(errs, svc.name+".host is required")
		}
		if svc.cfg.Port < 1 || svc.cfg.Port > 65535 {
			errs = append(errs, svc.name+".port must be in range 1..65535")
		}
		if svc.cfg.Timeout.Duration() <= 0 {
			errs = append(errs, svc.name+".timeout must be > 0")
		}
		if svc.cfg.KeepaliveTime.Duration() <= 0 {
			errs = append(errs, svc.name+".keepalive_time must be > 0")
		}
		if svc.cfg.KeepaliveTimeout.Duration() <= 0 {
			errs = append(errs, svc.name+".keepalive_timeout must be > 0")
		}
		if svc.cfg.KeepaliveTimeout.Duration() >= svc.cfg.KeepaliveTime.Duration() {
			errs = append(errs, svc.name+".keepalive_timeout must be < keepalive_time")
		}
	}

	r := c.GRPC.Resilience.Retry
	if r.MaxAttempts < 1 {
		errs = append(errs, "grpc.resilience.retry.max_attempts must be >= 1")
	}
	if r.InitialBackoff.Duration() <= 0 {
		errs = append(errs, "grpc.resilience.retry.initial_backoff must be > 0")
	}
	if r.MaxBackoff.Duration() < r.InitialBackoff.Duration() {
		errs = append(errs, "grpc.resilience.retry.max_backoff must be >= initial_backoff")
	}
	if r.BackoffMultiplier < 1 {
		errs = append(errs, "grpc.resilience.retry.backoff_multiplier must be >= 1")
	}
	switch r.Jitter {
	case "full", "decorrelated", "none":
	default:
		errs = append(errs, "grpc.resilience.retry.jitter must be full|decorrelated|none")
	}
	if r.PerAttemptTimeout.Duration() < 0 {
		errs = append(errs, "grpc.resilience.retry.per_attempt_timeout must be >= 0")
	}
	if len(r.RetryableCodes) == 0 {
		errs = append(errs, "grpc.resilience.retry.retryable_codes must list at least one code")
	}

	b := c.GRPC.Resilience.Breaker
	if b.FailureThreshold < 1 {
		errs = append(errs, "grpc.resilience.breaker.failure_threshold must be >= 1")
	}
	if b.SuccessThreshold < 1 {
		errs = append(errs, "grpc.resilience.breaker.success_threshold must be >= 1")
	}
	if b.OpenTimeout.Duration() <= 0 {
		errs = append(errs, "grpc.resilience.breaker.open_timeout must be > 0")
	}
	if b.HalfOpenMaxRequests < 1 {
		errs = append(errs, "grpc.resilience.breaker.half_open_max_requests must be >= 1")
	}
	if b.RequestTimeout.Duration() < 0 {
		errs = append(errs, "grpc.resilience.breaker.request_timeout must be >= 0")
	}
	if len(b.TripCodes) == 0 {
		errs = append(errs, "grpc.resilience.breaker.trip_codes must list at least one code")
	}

	if c.Async.TaskTimeout.Duration() <= 0 {
		errs = append(errs, "async_runner.task_timeout must be > 0")
	}
	if c.Async.ShutdownGrace.Duration() <= 0 {
		errs = append(errs, "async_runner.shutdown_grace must be > 0")
	}
	if c.Async.Workers <= 0 {
		errs = append(errs, "async_runner.workers must be > 0")
	}
	if c.Async.QueueSize <= 0 {
		errs = append(errs, "async_runner.queue_size must be > 0")
	}
	if c.Notify.Size <= 0 {
		errs = append(errs, "notification_buffer.size must be > 0")
	}
	if c.Notify.FlushInterval.Duration() <= 0 {
		errs = append(errs, "notification_buffer.flush_interval must be > 0")
	}
	if c.Notify.ShutdownTimeout.Duration() <= 0 {
		errs = append(errs, "notification_buffer.shutdown_timeout must be > 0")
	}
	if c.Replay.BatchSize <= 0 {
		errs = append(errs, "device_replay.batch_size must be > 0")
	}
	if c.GroupMessaging.MaxSyncGroups <= 0 {
		errs = append(errs, "group_messaging.max_sync_groups must be > 0")
	}
	if c.GroupMessaging.SyncStreamTimeout.Duration() <= 0 {
		errs = append(errs, "group_messaging.sync_stream_timeout must be > 0")
	}
	if c.GroupMessaging.MaxConcurrentSyncsPerSocket <= 0 {
		errs = append(errs, "group_messaging.max_concurrent_syncs_per_socket must be > 0")
	}
	if c.Bootstrap.LastMessageCount <= 0 {
		errs = append(errs, "bootstrap.last_message_count must be > 0")
	}
	if c.Bootstrap.ChatsBatchSize <= 0 {
		errs = append(errs, "bootstrap.chats_batch_size must be > 0")
	}
	if c.Bootstrap.EstimatedSecondsPerBatch <= 0 {
		errs = append(errs, "bootstrap.estimated_seconds_per_batch must be > 0")
	}
	if c.Bootstrap.EstimatedDurationMax <= 0 {
		errs = append(errs, "bootstrap.estimated_duration_max must be > 0")
	}
	if c.Bootstrap.TimeoutSeconds <= 0 {
		errs = append(errs, "bootstrap.timeout_seconds must be > 0")
	}
	if c.Identify.HeartbeatIntervalMs <= 0 {
		errs = append(errs, "identify.heartbeat_interval_ms must be > 0")
	}
	if c.Identify.InitialDelayMs <= 0 {
		errs = append(errs, "identify.initial_delay_ms must be > 0")
	}
	if c.Identify.MaxDelayMs <= 0 {
		errs = append(errs, "identify.max_delay_ms must be > 0")
	}
	if c.Identify.ContactsMaxPhoneNumbers <= 0 {
		errs = append(errs, "identify.contacts_max_phone_numbers must be > 0")
	}
	if c.Identify.DirectMessageEditWindowMinutes < 0 {
		errs = append(errs, "identify.direct_message_edit_window_minutes must be >= 0 (0 = default)")
	}
	if c.Identify.GroupMessageInfoWindowDays < 0 {
		errs = append(errs, "identify.group_message_info_window_days must be >= 0 (0 = default)")
	}
	if c.Identify.FileRetentionDays < 0 {
		errs = append(errs, "identify.file_retention_days must be >= 0 (0 = default)")
	}
	if c.Identify.CallIncomingMissedAfterSeconds < 0 {
		errs = append(errs, "identify.call_incoming_missed_after_seconds must be >= 0 (0 = default)")
	}
	if c.Auth.AccessTokenExpiryGracePeriod.Duration() <= 0 {
		errs = append(errs, "auth.access_token_expiry_grace_period must be > 0")
	}

	if c.RateLimit.LeaseBatch < 1 {
		errs = append(errs, "ratelimit.lease_batch must be >= 1")
	}
	if c.RateLimit.LeaseTTL.Duration() <= 0 {
		errs = append(errs, "ratelimit.lease_ttl must be > 0")
	}
	if c.RateLimit.L2Timeout.Duration() <= 0 {
		errs = append(errs, "ratelimit.l2_timeout must be > 0")
	}
	if strings.TrimSpace(c.RateLimit.UserIDHeader) == "" {
		errs = append(errs, "ratelimit.user_id_header is required")
	}
	if c.RateLimit.GroupSyncCapacity <= 0 {
		errs = append(errs, "ratelimit.group_sync_capacity must be > 0")
	}
	if c.RateLimit.GroupSyncRefillPerSec <= 0 {
		errs = append(errs, "ratelimit.group_sync_refill_per_sec must be > 0")
	}

	if c.Routing.InboxShards < 1 {
		errs = append(errs, "routing.inbox_shards must be >= 1")
	}
	if c.Routing.InboxQueueSize < 1 {
		errs = append(errs, "routing.inbox_queue_size must be >= 1")
	}
	if c.Routing.LeaseTTL.Duration() <= 0 {
		errs = append(errs, "routing.lease_ttl must be > 0")
	}
	if c.Routing.LeaseRenew.Duration() <= 0 || c.Routing.LeaseRenew.Duration() > c.Routing.LeaseTTL.Duration()/2 {
		errs = append(errs, "routing.lease_renew must be > 0 and <= lease_ttl/2")
	}
	if c.Routing.ReapGrace.Duration() <= 0 {
		errs = append(errs, "routing.reap_grace must be > 0")
	}
	if c.Routing.ReapScan.Duration() <= 0 {
		errs = append(errs, "routing.reap_scan must be > 0")
	}
	if c.Routing.ReapLockTTL.Duration() <= 0 {
		errs = append(errs, "routing.reap_lock_ttl must be > 0")
	}
	if c.Routing.ConnRefreshWindow.Duration() <= 0 {
		errs = append(errs, "routing.conn_refresh_window must be > 0")
	}
	if c.Routing.ExpectedClientHeartbeat.Duration() <= 0 {
		errs = append(errs, "routing.expected_client_heartbeat must be > 0")
	}
	if c.Routing.ConnTTL.Duration() <= c.Routing.LeaseTTL.Duration() {
		errs = append(errs, "routing.conn_ttl must be > lease_ttl")
	}
	if c.Routing.MinTTLFactor < 2 {
		errs = append(errs, "routing.min_ttl_factor must be >= 2")
	}
	factor := c.Routing.MinTTLFactor
	if factor < 2 {
		factor = 2
	}
	refreshCycle := c.Routing.ConnRefreshWindow.Duration()
	if c.Routing.ExpectedClientHeartbeat.Duration() > refreshCycle {
		refreshCycle = c.Routing.ExpectedClientHeartbeat.Duration()
	}
	if c.Routing.ConnTTL.Duration() < time.Duration(factor)*refreshCycle {
		errs = append(errs, "routing.conn_ttl must be >= min_ttl_factor * max(conn_refresh_window, expected_client_heartbeat)")
	}
	if c.Routing.ResolveCacheTTL.Duration() <= 0 {
		errs = append(errs, "routing.resolve_cache_ttl must be > 0")
	}
	if c.Routing.ResolveCacheMax < 1 {
		errs = append(errs, "routing.resolve_cache_max must be >= 1")
	}
	if c.Routing.DedupTTL.Duration() <= 0 {
		errs = append(errs, "routing.dedup_ttl must be > 0")
	}
	if c.Routing.DedupMax < 1 {
		errs = append(errs, "routing.dedup_max must be >= 1")
	}

	if strings.TrimSpace(c.Secrets.Otel.ExporterOTLPEndpoint) == "" {
		errs = append(errs, "OTEL_EXPORTER_OTLP_ENDPOINT is empty")
	}
	if strings.TrimSpace(c.Secrets.JWT.MobileAccessSecret) == "" {
		errs = append(errs, "JWT_MOBILE_ACCESS_SECRET is empty")
	}

	if len(errs) == 0 {
		return nil
	}
	return fmt.Errorf("%s", strings.Join(errs, "\n"))
}
