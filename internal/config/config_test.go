package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

func TestMaskSecret(t *testing.T) {
	got := MaskSecret("secret")
	if got != "**** (6 chars)" {
		t.Fatalf("MaskSecret: %q", got)
	}
}

func TestDurationYAML(t *testing.T) {
	var d Duration
	if err := yaml.Unmarshal([]byte("30m"), &d); err != nil {
		t.Fatal(err)
	}
	if d.Duration().Minutes() != 30 {
		t.Fatalf("got %s", d.Duration())
	}
}

func TestRedisPortAndDB(t *testing.T) {
	s := RedisSecrets{Host: "localhost", Port: "6379", DB: "0"}
	addr, err := s.Addr()
	if err != nil || addr != "localhost:6379" {
		t.Fatalf("addr=%q err=%v", addr, err)
	}
	if _, err := (RedisSecrets{Port: "0"}).RedisPort(); err == nil {
		t.Fatal("port 0 should fail")
	}
	if _, err := (RedisSecrets{DB: "-1"}).RedisDB(); err == nil {
		t.Fatal("db -1 should fail")
	}
}

func TestValidateIdentityMismatch(t *testing.T) {
	cfg := mustLoadYAML(t, "develop")
	err := cfg.Validate("other-service", "develop")
	if err == nil {
		t.Fatal("expected identity mismatch")
	}
	if !strings.Contains(err.Error(), "CONFKIT_SERVICE") {
		t.Fatalf("error should mention CONFKIT_SERVICE: %v", err)
	}
	if !strings.Contains(err.Error(), "other-service") {
		t.Fatalf("error should include both values: %v", err)
	}
}

func TestValidateSamplerOutOfRange(t *testing.T) {
	cfg := mustLoadYAML(t, "develop")
	cfg.Otel.TracesSamplerArg = 1.5
	err := cfg.Validate("socket-gateway-service", "develop")
	if err == nil || !strings.Contains(err.Error(), "traces_sampler_arg") {
		t.Fatalf("expected sampler error, got %v", err)
	}
}

func TestValidateOKWithSecrets(t *testing.T) {
	cfg := mustLoadYAML(t, "develop")
	fillTestSecrets(cfg)
	if err := cfg.Validate("socket-gateway-service", "develop"); err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.ToInfra(); err != nil {
		t.Fatal(err)
	}
}

func TestDevelopYAMLParses(t *testing.T) {
	cfg := mustLoadYAML(t, "develop")
	if cfg.Identity.ServiceName != "socket-gateway-service" {
		t.Fatalf("service_name=%q", cfg.Identity.ServiceName)
	}
	if cfg.GroupMessaging.MaxSyncGroups != 5 {
		t.Fatalf("max_sync_groups=%d", cfg.GroupMessaging.MaxSyncGroups)
	}
	if cfg.GroupMessaging.SyncStreamTimeout.Duration() != 60*time.Second {
		t.Fatalf("sync_stream_timeout=%s", cfg.GroupMessaging.SyncStreamTimeout.Duration())
	}
	if cfg.GroupMessaging.MaxConcurrentSyncsPerSocket != 5 {
		t.Fatalf("max_concurrent_syncs_per_socket=%d", cfg.GroupMessaging.MaxConcurrentSyncsPerSocket)
	}
	if cfg.RateLimit.GroupSyncCapacity != 6 {
		t.Fatalf("group_sync_capacity=%v", cfg.RateLimit.GroupSyncCapacity)
	}
	if cfg.RateLimit.GroupSyncRefillPerSec != 1 {
		t.Fatalf("group_sync_refill_per_sec=%v", cfg.RateLimit.GroupSyncRefillPerSec)
	}
	if cfg.Identify.ContactsMaxPhoneNumbers != 300 {
		t.Fatalf("contacts=%d", cfg.Identify.ContactsMaxPhoneNumbers)
	}
	if cfg.Identify.DirectMessageEditWindowMinutes != 30 {
		t.Fatalf("direct_message_edit_window_minutes=%d", cfg.Identify.DirectMessageEditWindowMinutes)
	}
	if cfg.Identify.GroupMessageInfoWindowDays != 7 {
		t.Fatalf("group_message_info_window_days=%d", cfg.Identify.GroupMessageInfoWindowDays)
	}
	if cfg.Identify.FileRetentionDays != 60 {
		t.Fatalf("file_retention_days=%d", cfg.Identify.FileRetentionDays)
	}
	if cfg.Identify.CallIncomingMissedAfterSeconds != 120 {
		t.Fatalf("call_incoming_missed_after_seconds=%d", cfg.Identify.CallIncomingMissedAfterSeconds)
	}
	if cfg.Redis.PoolSize != 100 {
		t.Fatalf("pool=%d", cfg.Redis.PoolSize)
	}
	if cfg.Redis.TTL.BootstrapSession.Duration() != 2*time.Hour {
		t.Fatalf("bootstrap_session ttl=%s", cfg.Redis.TTL.BootstrapSession.Duration())
	}
	if cfg.Redis.TTL.DirectMessageID.Duration() != 24*time.Hour {
		t.Fatalf("direct_message_id ttl=%s", cfg.Redis.TTL.DirectMessageID.Duration())
	}
}

func TestRedisTimeoutsYAMLAndMapping(t *testing.T) {
	for _, env := range []string{"develop", "qa", "local"} {
		cfg := mustLoadYAML(t, env)
		fillTestSecrets(cfg)
		inf, err := cfg.ToInfra()
		if err != nil {
			t.Fatalf("%s: %v", env, err)
		}
		r := inf.Redis
		if r.DialTimeout != 2*time.Second || r.ReadTimeout != 500*time.Millisecond ||
			r.WriteTimeout != 500*time.Millisecond || r.PoolTimeout != time.Second {
			t.Fatalf("%s redis timeouts dial=%s read=%s write=%s pool=%s",
				env, r.DialTimeout, r.ReadTimeout, r.WriteTimeout, r.PoolTimeout)
		}
	}
}

func TestValidateRedisTimeoutsRequired(t *testing.T) {
	for _, name := range []string{"dial", "read", "write", "pool"} {
		t.Run(name, func(t *testing.T) {
			cfg := mustLoadYAML(t, "develop")
			fillTestSecrets(cfg)
			switch name {
			case "dial":
				cfg.Redis.Timeouts.Dial = Duration{}
			case "read":
				cfg.Redis.Timeouts.Read = Duration{}
			case "write":
				cfg.Redis.Timeouts.Write = Duration{}
			case "pool":
				cfg.Redis.Timeouts.Pool = Duration{}
			}
			err := cfg.Validate("socket-gateway-service", "develop")
			if err == nil || !strings.Contains(err.Error(), "redis.timeouts."+name) {
				t.Fatalf("expected redis.timeouts.%s error, got %v", name, err)
			}
		})
	}
}

func TestQAAndLocalEnvironments(t *testing.T) {
	for _, env := range []string{"qa", "local"} {
		cfg := mustLoadYAML(t, env)
		if cfg.Identity.Environment != env {
			t.Fatalf("%s identity.environment=%q", env, cfg.Identity.Environment)
		}
		if cfg.Otel.DeploymentEnvironment != env {
			t.Fatalf("%s otel.deployment_environment=%q", env, cfg.Otel.DeploymentEnvironment)
		}
	}
}

func TestSocketLanesYAMLAndMapping(t *testing.T) {
	for _, env := range []string{"develop", "qa", "local"} {
		cfg := mustLoadYAML(t, env)
		fillTestSecrets(cfg)
		inf, err := cfg.ToInfra()
		if err != nil {
			t.Fatal(err)
		}
		l := inf.SocketIO.Lanes
		if !l.Enabled || l.QueueCapacity != 100 || l.QueueCapacityOverrides["default"] != 256 ||
			l.EventTimeout != 20*time.Second || l.OverflowDisconnectAfter != 0 || l.OnAbandonLimit != "reject" || l.MaxPauseMultiplier != 3 {
			t.Fatalf("%s lanes=%+v", env, l)
		}
	}
}

func TestSocketLanesEnabledDefaultsToTrue(t *testing.T) {
	if !(SocketLanesConfig{}).IsEnabled() {
		t.Fatal("omitted enabled must mean true")
	}
	off := false
	if (SocketLanesConfig{Enabled: &off}).IsEnabled() {
		t.Fatal("enabled: false must disable lanes")
	}
}

func TestValidateSocketLanesRejectsNegatives(t *testing.T) {
	cfg := mustLoadYAML(t, "develop")
	fillTestSecrets(cfg)
	cfg.SocketIO.Lanes.QueueCapacity = -1
	cfg.SocketIO.Lanes.QueueCapacityOverrides = map[string]int{"chat": 0}
	cfg.SocketIO.Lanes.EventTimeout = Duration{d: -time.Second}
	cfg.SocketIO.Lanes.OverflowDisconnectAfter = -1
	cfg.SocketIO.Lanes.OnAbandonLimit = "off"
	cfg.SocketIO.Lanes.MaxPauseMultiplier = -1
	err := cfg.Validate("socket-gateway-service", "develop")
	if err == nil {
		t.Fatal("expected lane validation errors")
	}
	for _, want := range []string{"queue_capacity must", "queue_capacity_overrides.chat", "event_timeout", "overflow_disconnect_after", "on_abandon_limit", "max_pause_multiplier"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error should mention %q: %v", want, err)
		}
	}
}

func TestGroupSyncYAMLAndMapping(t *testing.T) {
	for _, env := range []string{"develop", "qa", "local"} {
		cfg := mustLoadYAML(t, env)
		fillTestSecrets(cfg)
		if err := cfg.Validate("socket-gateway-service", env); err != nil {
			t.Fatalf("%s validate: %v", env, err)
		}
		inf, err := cfg.ToInfra()
		if err != nil {
			t.Fatalf("%s ToInfra: %v", env, err)
		}
		gm := inf.GroupMessaging
		if gm.MaxSyncGroups != 5 || gm.SyncStreamTimeout != 60*time.Second || gm.MaxConcurrentSyncsPerSocket != 5 {
			t.Fatalf("%s group_messaging=%+v", env, gm)
		}
		rl := inf.RateLimit
		if rl.GroupSyncCapacity != 6 || rl.GroupSyncRefillPerSec != 1 {
			t.Fatalf("%s ratelimit group_sync cap=%v refill=%v", env, rl.GroupSyncCapacity, rl.GroupSyncRefillPerSec)
		}
	}
}

func TestValidateGroupSyncConfigRejectsNonPositive(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*Config)
		want   string
	}{
		{
			name:   "max_sync_groups_zero",
			mutate: func(c *Config) { c.GroupMessaging.MaxSyncGroups = 0 },
			want:   "group_messaging.max_sync_groups",
		},
		{
			name:   "max_sync_groups_negative",
			mutate: func(c *Config) { c.GroupMessaging.MaxSyncGroups = -1 },
			want:   "group_messaging.max_sync_groups",
		},
		{
			name:   "sync_stream_timeout_zero",
			mutate: func(c *Config) { c.GroupMessaging.SyncStreamTimeout = Duration{} },
			want:   "group_messaging.sync_stream_timeout",
		},
		{
			name:   "sync_stream_timeout_negative",
			mutate: func(c *Config) { c.GroupMessaging.SyncStreamTimeout = Duration{d: -time.Second} },
			want:   "group_messaging.sync_stream_timeout",
		},
		{
			name:   "max_concurrent_syncs_per_socket_zero",
			mutate: func(c *Config) { c.GroupMessaging.MaxConcurrentSyncsPerSocket = 0 },
			want:   "group_messaging.max_concurrent_syncs_per_socket",
		},
		{
			name:   "group_sync_capacity_zero",
			mutate: func(c *Config) { c.RateLimit.GroupSyncCapacity = 0 },
			want:   "ratelimit.group_sync_capacity",
		},
		{
			name:   "group_sync_refill_per_sec_zero",
			mutate: func(c *Config) { c.RateLimit.GroupSyncRefillPerSec = 0 },
			want:   "ratelimit.group_sync_refill_per_sec",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := mustLoadYAML(t, "develop")
			fillTestSecrets(cfg)
			tc.mutate(cfg)
			err := cfg.Validate("socket-gateway-service", "develop")
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected error mentioning %q, got %v", tc.want, err)
			}
		})
	}
}

func mustLoadYAML(t *testing.T, env string) *Config {
	t.Helper()
	path := filepath.Join("..", "..", "config", "config."+env+".yaml")
	if _, err := os.Stat(path); err != nil {
		path = filepath.Join("config", "config."+env+".yaml")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		// tests run with package dir as cwd
		wd, _ := os.Getwd()
		t.Fatalf("read yaml from %s (cwd %s): %v", path, wd, err)
	}
	var cfg Config
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		t.Fatal(err)
	}
	return &cfg
}

func fillTestSecrets(cfg *Config) {
	cfg.Secrets = Secrets{
		Redis: RedisSecrets{Host: "localhost", Port: "6379", Password: "p", DB: "0"},
		Kafka: KafkaSecrets{Brokers: "localhost:9092", Username: "u", Password: "p"},
		Otel:  OtelSecrets{ExporterOTLPEndpoint: "127.0.0.1:4317", ServiceVersion: "0.0.0"},
		JWT:   JWTSecrets{MobileAccessSecret: "mobile-access-secret-mobile-access-secret"},
		GRPC: GRPCSecrets{
			UserPresenceAPIKey:     "k",
			UserAccountAPIKey:      "k",
			MediaAPIKey:            "k",
			UserDeviceCacheAPIKey:  "k",
			DeviceEventStoreAPIKey: "k",
			MessageStateAPIKey:     "k",
			GroupMessagingAPIKey:   "k",
			DeviceSyncAPIKey:       "k",
		},
		NATS: NATSSecrets{URL: "nats://localhost:4222", User: "app", Password: "pass"},
	}
}

func TestDeviceSyncGRPCYAMLAndValidation(t *testing.T) {
	for _, env := range []string{"develop", "qa", "local"} {
		t.Run(env, func(t *testing.T) {
			cfg := mustLoadYAML(t, env)
			fillTestSecrets(cfg)
			if cfg.GRPC.DeviceSync.Host == "" || cfg.GRPC.DeviceSync.Port == 0 {
				t.Fatalf("grpc.device_sync not configured: %+v", cfg.GRPC.DeviceSync)
			}
			if cfg.GRPC.DeviceSync.Timeout.Duration() != 10*time.Second {
				t.Fatalf("grpc.device_sync.timeout=%s", cfg.GRPC.DeviceSync.Timeout.Duration())
			}
			inf, err := cfg.ToInfra()
			if err != nil {
				t.Fatal(err)
			}
			if inf.GRPC.DeviceSync.APIKey != "k" {
				t.Fatalf("device_sync api key not mapped")
			}

			cfg.GRPC.DeviceSync = GRPCServiceConfig{}
			err = cfg.Validate("socket-gateway-service", env)
			if err == nil || !strings.Contains(err.Error(), "grpc.device_sync.host is required") {
				t.Fatalf("expected grpc.device_sync.host error, got %v", err)
			}
		})
	}
}
