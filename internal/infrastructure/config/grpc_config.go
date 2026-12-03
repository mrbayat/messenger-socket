package config

import (
	"strconv"
	"time"
)

// GRPCServiceConfig describes the connection settings for a single
// downstream gRPC service. Every gRPC service the gateway calls gets its
// own block in env (HOST/PORT/API_KEY/TIMEOUT/KEEPALIVE_TIME/...) and is
// modelled by one instance of this struct.
//
// KEEPALIVE NOTE (production-critical):
//
//	KeepalivePermitWithoutStream controls whether the client sends
//	HTTP/2 PING frames on an IDLE connection (no active RPCs). The
//	default gRPC server policy is `EnforcementPolicy{MinTime: 5 min,
//	PermitWithoutStream: false}` — if a client violates it (e.g.,
//	pings every 30s on an idle connection), the server emits
//	GOAWAY ENHANCE_YOUR_CALM ("too_many_pings") and tears the
//	connection down.
//
//	SAFE production default: KeepalivePermitWithoutStream = false.
//	The client only pings while there are active streams, so idle
//	connections stay quiet and the server is never tempted to
//	close them on policy grounds. Reconnects happen lazily on the
//	next RPC; grpc.NewClient already supports non-blocking dial.
//
//	If the downstream server explicitly configures a permissive
//	keepalive enforcement policy (KEEPALIVE_PERMIT_WITHOUT_STREAM=true
//	+ a small MinTime), the client side can set this flag to true
//	to keep idle connections warm through NAT/load-balancer
//	timeouts. Coordinate with the server's operator before flipping.
type GRPCServiceConfig struct {
	Host                         string
	Port                         int
	APIKey                       string
	Timeout                      time.Duration
	KeepaliveTime                time.Duration
	KeepaliveTimeout             time.Duration
	KeepalivePermitWithoutStream bool
	Insecure                     bool

	// Retry and Breaker are the resolved per-service resilience policies
	// (global GRPC_RESILIENCE_* defaults overlaid with any
	// <PREFIX>_RESILIENCE_* overrides). The connection manager turns them
	// into the retry + circuit-breaker interceptors at dial time.
	Retry   RetryPolicyConfig
	Breaker BreakerPolicyConfig
}

// Address renders host:port — the format grpc.NewClient accepts.
func (c GRPCServiceConfig) Address() string {
	return c.Host + ":" + strconv.Itoa(c.Port)
}

// Validate enforces field presence and basic sanity. Empty API_KEY is
// allowed in dev (insecure=true); production deployments are expected to
// set it. The metadata interceptor skips injection on empty keys.
func (c GRPCServiceConfig) Validate(prefix string) error {
	if c.Host == "" {
		return missingField(prefix + "_HOST")
	}
	if c.Port <= 0 || c.Port > 65535 {
		return invalidValue(prefix+"_PORT", "must be in range 1..65535")
	}
	if c.Timeout <= 0 {
		return invalidValue(prefix+"_TIMEOUT", "must be > 0")
	}
	if c.KeepaliveTime <= 0 {
		return invalidValue(prefix+"_KEEPALIVE_TIME", "must be > 0")
	}
	if c.KeepaliveTimeout <= 0 {
		return invalidValue(prefix+"_KEEPALIVE_TIMEOUT", "must be > 0")
	}
	if c.KeepaliveTimeout >= c.KeepaliveTime {
		return invalidValue(prefix+"_KEEPALIVE_TIMEOUT", "must be < "+prefix+"_KEEPALIVE_TIME")
	}
	if err := c.Retry.Validate(prefix + "_RESILIENCE_RETRY"); err != nil {
		return err
	}
	if err := c.Breaker.Validate(prefix + "_RESILIENCE_BREAKER"); err != nil {
		return err
	}
	return nil
}

// GRPCConfig aggregates one GRPCServiceConfig per downstream service.
// Add a new service: append a sub-struct, register it in Load() with the
// matching env prefix, and call Validate on it from GRPCConfig.Validate.
type GRPCConfig struct {
	UserPresence     GRPCServiceConfig
	UserAccount      GRPCServiceConfig
	Media            GRPCServiceConfig
	UserDeviceCache  GRPCServiceConfig
	DeviceEventStore GRPCServiceConfig
	MessageState     GRPCServiceConfig
	GroupMessaging   GRPCServiceConfig
	DeviceSync       GRPCServiceConfig
}

// Validate runs each sub-config's Validate.
func (c GRPCConfig) Validate() error {
	if err := c.UserPresence.Validate("USER_PRESENCE_GRPC"); err != nil {
		return err
	}
	if err := c.UserAccount.Validate("USER_ACCOUNT_GRPC"); err != nil {
		return err
	}
	if err := c.Media.Validate("MEDIA_GRPC"); err != nil {
		return err
	}
	if err := c.UserDeviceCache.Validate("USER_DEVICE_CACHE_GRPC"); err != nil {
		return err
	}
	if err := c.DeviceEventStore.Validate("DEVICE_EVENT_STORE_GRPC"); err != nil {
		return err
	}
	if err := c.MessageState.Validate("MESSAGE_STATE_GRPC"); err != nil {
		return err
	}
	if err := c.GroupMessaging.Validate("GROUP_MESSAGING_GRPC"); err != nil {
		return err
	}
	if err := c.DeviceSync.Validate("DEVICE_SYNC_GRPC"); err != nil {
		return err
	}
	return nil
}
