package config

import (
	"maps"
	"strings"

	infracfg "socket-gateway-service/internal/infrastructure/config"
)

// ToInfra maps this process config onto the existing adapter structs.
func (c *Config) ToInfra() (*infracfg.Config, error) {
	addr, err := c.Secrets.Redis.Addr()
	if err != nil {
		return nil, err
	}
	db, err := c.Secrets.Redis.RedisDB()
	if err != nil {
		return nil, err
	}

	retry := infracfg.RetryPolicyConfig{
		Enabled:           c.GRPC.Resilience.Retry.Enabled,
		MaxAttempts:       c.GRPC.Resilience.Retry.MaxAttempts,
		InitialBackoff:    c.GRPC.Resilience.Retry.InitialBackoff.Duration(),
		MaxBackoff:        c.GRPC.Resilience.Retry.MaxBackoff.Duration(),
		BackoffMultiplier: c.GRPC.Resilience.Retry.BackoffMultiplier,
		Jitter:            c.GRPC.Resilience.Retry.Jitter,
		PerAttemptTimeout: c.GRPC.Resilience.Retry.PerAttemptTimeout.Duration(),
		RetryableCodes:    append([]string(nil), c.GRPC.Resilience.Retry.RetryableCodes...),
	}
	breaker := infracfg.BreakerPolicyConfig{
		Enabled:             c.GRPC.Resilience.Breaker.Enabled,
		FailureThreshold:    c.GRPC.Resilience.Breaker.FailureThreshold,
		SuccessThreshold:    c.GRPC.Resilience.Breaker.SuccessThreshold,
		OpenTimeout:         c.GRPC.Resilience.Breaker.OpenTimeout.Duration(),
		HalfOpenMaxRequests: c.GRPC.Resilience.Breaker.HalfOpenMaxRequests,
		RequestTimeout:      c.GRPC.Resilience.Breaker.RequestTimeout.Duration(),
		TripCodes:           append([]string(nil), c.GRPC.Resilience.Breaker.TripCodes...),
	}

	grpcSvc := func(svc GRPCServiceConfig, apiKey string) infracfg.GRPCServiceConfig {
		return infracfg.GRPCServiceConfig{
			Host:                         svc.Host,
			Port:                         svc.Port,
			APIKey:                       apiKey,
			Timeout:                      svc.Timeout.Duration(),
			KeepaliveTime:                svc.KeepaliveTime.Duration(),
			KeepaliveTimeout:             svc.KeepaliveTimeout.Duration(),
			KeepalivePermitWithoutStream: svc.KeepalivePermitWithoutStream,
			Insecure:                     svc.Insecure,
			Retry:                        retry,
			Breaker:                      breaker,
		}
	}

	out := &infracfg.Config{
		App: infracfg.AppConfig{
			Name: c.Identity.ServiceName,
			Env:  c.Identity.Environment,
			Port: c.Server.InternalPort,
		},
		Redis: infracfg.RedisConfig{
			Addr:         addr,
			Password:     c.Secrets.Redis.Password,
			DB:           db,
			PoolSize:     c.Redis.PoolSize,
			MinIdleConns: c.Redis.MinIdleConns,
			DialTimeout:  c.Redis.Timeouts.Dial.Duration(),
			ReadTimeout:  c.Redis.Timeouts.Read.Duration(),
			WriteTimeout: c.Redis.Timeouts.Write.Duration(),
			PoolTimeout:  c.Redis.Timeouts.Pool.Duration(),
		},
		RedisTTL: infracfg.RedisTTLConfig{
			AdminOnlineDevice:   c.Redis.TTL.AdminOnlineDevice.Duration(),
			PresenceSubscribers: c.Redis.TTL.PresenceSubscribers.Duration(),
			CallRoom:            c.Redis.TTL.CallRoom.Duration(),
			CallMembers:         c.Redis.TTL.CallMembers.Duration(),
			BootstrapSession:    c.Redis.TTL.BootstrapSession.Duration(),
			BootstrapBatch:      c.Redis.TTL.BootstrapBatch.Duration(),
			DirectMessageID:     c.Redis.TTL.DirectMessageID.Duration(),
		},
		Kafka: infracfg.KafkaConfig{
			Brokers:               splitCSV(c.Secrets.Kafka.Brokers),
			ClientID:              c.Kafka.ClientID,
			ConsumerGroup:         c.Kafka.ConsumerGroup,
			SASLEnabled:           c.Kafka.SASLEnabled,
			SASLMechanism:         infracfg.KafkaSASLMechanism(strings.ToUpper(c.Kafka.SASLMechanism)),
			SASLUsername:          c.Secrets.Kafka.Username,
			SASLPassword:          c.Secrets.Kafka.Password,
			TLSEnabled:            c.Kafka.TLSEnabled,
			TLSInsecureSkipVerify: c.Kafka.TLSInsecureSkipVerify,
		},
		NATS: infracfg.NATSConfig{
			URL:                    splitCSV(c.Secrets.NATS.URL),
			ClientName:             c.NATS.ClientName,
			User:                   c.Secrets.NATS.User,
			Password:               c.Secrets.NATS.Password,
			ConnectTimeoutSec:      int(c.NATS.ConnectTimeout.Duration().Seconds()),
			ReconnectWaitSec:       int(c.NATS.ReconnectWait.Duration().Seconds()),
			MaxReconnects:          c.NATS.MaxReconnects,
			PingIntervalSec:        int(c.NATS.PingInterval.Duration().Seconds()),
			ConsumerQueueGroup:     c.NATS.ConsumerQueueGroup,
			DeviceHeartbeatSubject: c.NATS.DeviceHeartbeatSubject,
			DeviceOnlineSubject:    c.NATS.DeviceOnlineSubject,
			DeviceOfflineSubject:   c.NATS.DeviceOfflineSubject,
			UserPresenceSubject:    c.NATS.UserPresenceSubject,
			MediaEventSubject:      c.NATS.MediaEventSubject,
		},
		SocketIO: infracfg.SocketIOConfig{
			Path:                 c.SocketIO.Path,
			PingInterval:         c.SocketIO.PingInterval.Duration(),
			PingTimeout:          c.SocketIO.PingTimeout.Duration(),
			MaxHTTPBufferSize:    c.SocketIO.MaxHTTPBufferSize,
			WebSocketOnly:        c.SocketIO.WebSocketOnly,
			CORSAllowedOrigins:   append([]string(nil), c.SocketIO.CORSAllowedOrigins...),
			CORSAllowCredentials: c.SocketIO.CORSAllowCredentials,
			AdapterChannelPrefix: c.SocketIO.AdapterChannelPrefix,
			Lanes: infracfg.SocketLanesConfig{
				Enabled:                 c.SocketIO.Lanes.IsEnabled(),
				QueueCapacity:           c.SocketIO.Lanes.QueueCapacity,
				QueueCapacityOverrides:  maps.Clone(c.SocketIO.Lanes.QueueCapacityOverrides),
				EventTimeout:            c.SocketIO.Lanes.EventTimeout.Duration(),
				OverflowDisconnectAfter: c.SocketIO.Lanes.OverflowDisconnectAfter,
				OnAbandonLimit:          c.SocketIO.Lanes.OnAbandonLimit,
				MaxPauseMultiplier:      c.SocketIO.Lanes.MaxPauseMultiplier,
			},
		},
		GRPC: infracfg.GRPCConfig{
			UserPresence:     grpcSvc(c.GRPC.UserPresence, c.Secrets.GRPC.UserPresenceAPIKey),
			UserAccount:      grpcSvc(c.GRPC.UserAccount, c.Secrets.GRPC.UserAccountAPIKey),
			Media:            grpcSvc(c.GRPC.Media, c.Secrets.GRPC.MediaAPIKey),
			UserDeviceCache:  grpcSvc(c.GRPC.UserDeviceCache, c.Secrets.GRPC.UserDeviceCacheAPIKey),
			DeviceEventStore: grpcSvc(c.GRPC.DeviceEventStore, c.Secrets.GRPC.DeviceEventStoreAPIKey),
			MessageState:     grpcSvc(c.GRPC.MessageState, c.Secrets.GRPC.MessageStateAPIKey),
			Group:            grpcSvc(c.GRPC.Group, c.Secrets.GRPC.GroupAPIKey),
			GroupMessaging:   grpcSvc(c.GRPC.GroupMessaging, c.Secrets.GRPC.GroupMessagingAPIKey),
		},
		AsyncRunner: infracfg.AsyncRunnerConfig{
			TaskTimeout:   c.Async.TaskTimeout.Duration(),
			ShutdownGrace: c.Async.ShutdownGrace.Duration(),
			Workers:       c.Async.Workers,
			QueueSize:     c.Async.QueueSize,
		},
		NotificationBuffer: infracfg.NotificationBufferConfig{
			Size:               c.Notify.Size,
			FlushIntervalMs:    int(c.Notify.FlushInterval.Duration().Milliseconds()),
			ShutdownTimeoutSec: int(c.Notify.ShutdownTimeout.Duration().Seconds()),
		},
		DeviceReplay: infracfg.DeviceReplayConfig{BatchSize: c.Replay.BatchSize},
		GroupMessaging: infracfg.GroupMessagingConfig{
			MaxSyncGroups:               c.GroupMessaging.MaxSyncGroups,
			SyncStreamTimeout:           c.GroupMessaging.SyncStreamTimeout.Duration(),
			MaxConcurrentSyncsPerSocket: c.GroupMessaging.MaxConcurrentSyncsPerSocket,
		},
		Bootstrap: infracfg.BootstrapConfig{
			LastMessageCount:         c.Bootstrap.LastMessageCount,
			ChatsBatchSize:           c.Bootstrap.ChatsBatchSize,
			EstimatedSecondsPerBatch: c.Bootstrap.EstimatedSecondsPerBatch,
			EstimatedDurationMax:     c.Bootstrap.EstimatedDurationMax,
			TimeoutSeconds:           c.Bootstrap.TimeoutSeconds,
		},
		Identify: infracfg.IdentifyConfig{
			HeartbeatIntervalMs:     c.Identify.HeartbeatIntervalMs,
			InitialDelayMs:          c.Identify.InitialDelayMs,
			MaxDelayMs:              c.Identify.MaxDelayMs,
			BackoffMultiplier:       c.Identify.BackoffMultiplier,
			JitterPercentage:        c.Identify.JitterPercentage,
			MaxAttempts:             c.Identify.MaxAttempts,
			ContactsMaxPhoneNumbers: c.Identify.ContactsMaxPhoneNumbers,

			DirectMessageEditWindowMinutes: c.Identify.DirectMessageEditWindowMinutes,
			GroupMessageInfoWindowDays:     c.Identify.GroupMessageInfoWindowDays,
			FileRetentionDays:              c.Identify.FileRetentionDays,

			CallIncomingMissedAfterSeconds: c.Identify.CallIncomingMissedAfterSeconds,
		},
		Auth: infracfg.AuthConfig{
			AccessTokenExpiryGracePeriod: c.Auth.AccessTokenExpiryGracePeriod.Duration(),
		},
		JWT: infracfg.JWTConfig{MobileAccessSecret: c.Secrets.JWT.MobileAccessSecret},
		RateLimit: infracfg.RateLimitConfig{
			Enabled:                       c.RateLimit.Enabled,
			LeaseBatch:                    c.RateLimit.LeaseBatch,
			LeaseTTL:                      c.RateLimit.LeaseTTL.Duration(),
			L2Timeout:                     c.RateLimit.L2Timeout.Duration(),
			KeyTTL:                        c.RateLimit.KeyTTL.Duration(),
			L1MaxKeys:                     c.RateLimit.L1MaxKeys,
			L1SweepInterval:               c.RateLimit.L1SweepInterval.Duration(),
			IPMultiplier:                  c.RateLimit.IPMultiplier,
			UserIDHeader:                  c.RateLimit.UserIDHeader,
			RealIPHeader:                  c.RateLimit.RealIPHeader,
			RejectOnMissingUser:           c.RateLimit.RejectOnMissingUser,
			DenyLogSampleN:                c.RateLimit.DenyLogSampleN,
			FailOpenLogSampleN:            c.RateLimit.FailOpenLogSampleN,
			SendCapacity:                  c.RateLimit.SendCapacity,
			SendRefillPerSec:              c.RateLimit.SendRefillPerSec,
			MutateCapacity:                c.RateLimit.MutateCapacity,
			MutateRefillPerSec:            c.RateLimit.MutateRefillPerSec,
			SignalCapacity:                c.RateLimit.SignalCapacity,
			SignalRefillPerSec:            c.RateLimit.SignalRefillPerSec,
			ReadCapacity:                  c.RateLimit.ReadCapacity,
			ReadRefillPerSec:              c.RateLimit.ReadRefillPerSec,
			RoomCapacity:                  c.RateLimit.RoomCapacity,
			RoomRefillPerSec:              c.RateLimit.RoomRefillPerSec,
			AuthCapacity:                  c.RateLimit.AuthCapacity,
			AuthRefillPerSec:              c.RateLimit.AuthRefillPerSec,
			BootstrapCapacity:             c.RateLimit.BootstrapCapacity,
			BootstrapRefillPerSec:         c.RateLimit.BootstrapRefillPerSec,
			BootstrapTransferCapacity:     c.RateLimit.BootstrapTransferCapacity,
			BootstrapTransferRefillPerSec: c.RateLimit.BootstrapTransferRefillPerSec,
			CallInitCapacity:              c.RateLimit.CallInitCapacity,
			CallInitRefillPerSec:          c.RateLimit.CallInitRefillPerSec,
			CallSignalCapacity:            c.RateLimit.CallSignalCapacity,
			CallSignalRefillPerSec:        c.RateLimit.CallSignalRefillPerSec,
			GroupSyncCapacity:             c.RateLimit.GroupSyncCapacity,
			GroupSyncRefillPerSec:         c.RateLimit.GroupSyncRefillPerSec,
			DefaultCapacity:               c.RateLimit.DefaultCapacity,
			DefaultRefillPerSec:           c.RateLimit.DefaultRefillPerSec,
		},
		Routing: infracfg.RoutingConfig{
			NodeID:                  c.Routing.NodeID,
			InboxShards:             c.Routing.InboxShards,
			InboxQueueSize:          c.Routing.InboxQueueSize,
			LeaseTTL:                c.Routing.LeaseTTL.Duration(),
			LeaseRenew:              c.Routing.LeaseRenew.Duration(),
			ReapGrace:               c.Routing.ReapGrace.Duration(),
			ReapScan:                c.Routing.ReapScan.Duration(),
			ReapLockTTL:             c.Routing.ReapLockTTL.Duration(),
			ConnTTL:                 c.Routing.ConnTTL.Duration(),
			ConnRefreshWindow:       c.Routing.ConnRefreshWindow.Duration(),
			ExpectedClientHeartbeat: c.Routing.ExpectedClientHeartbeat.Duration(),
			MinTTLFactor:            c.Routing.MinTTLFactor,
			ResolveCacheTTL:         c.Routing.ResolveCacheTTL.Duration(),
			ResolveCacheMax:         c.Routing.ResolveCacheMax,
			DedupTTL:                c.Routing.DedupTTL.Duration(),
			DedupMax:                c.Routing.DedupMax,
		},
		OTEL: infracfg.OTELConfig{
			ServiceName:      c.Otel.ServiceName,
			ServiceNamespace: c.Otel.Namespace,
			ServiceVersion:   c.Secrets.Otel.ServiceVersion,
			Environment:      c.Otel.DeploymentEnvironment,
			OTLPEndpoint:     c.Secrets.Otel.ExporterOTLPEndpoint,
			OTLPInsecure:     c.Otel.OTLPInsecure,
			TracesSamplerArg: c.Otel.TracesSamplerArg,
		},
	}
	return out, nil
}
