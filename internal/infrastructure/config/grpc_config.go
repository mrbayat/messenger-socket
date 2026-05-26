package config

import (
	"strconv"
	"time"
)

// GRPCServiceConfig describes the connection settings for a single
// downstream gRPC service. Every gRPC service the gateway calls gets its
// own block in env (HOST/PORT/API_KEY/TIMEOUT/KEEPALIVE_TIME/...) and is
// modelled by one instance of this struct.
type GRPCServiceConfig struct {
	Host             string
	Port             int
	APIKey           string
	Timeout          time.Duration
	KeepaliveTime    time.Duration
	KeepaliveTimeout time.Duration
	Insecure         bool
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
	return nil
}

// GRPCConfig aggregates one GRPCServiceConfig per downstream service.
// Add a new service: append a sub-struct, register it in Load() with the
// matching env prefix, and call Validate on it from GRPCConfig.Validate.
type GRPCConfig struct {
	UserPresence    GRPCServiceConfig
	UserAccount     GRPCServiceConfig
	GroupChat       GRPCServiceConfig
	Media           GRPCServiceConfig
	UserDeviceCache GRPCServiceConfig
}

// Validate runs each sub-config's Validate.
func (c GRPCConfig) Validate() error {
	if err := c.UserPresence.Validate("USER_PRESENCE_GRPC"); err != nil {
		return err
	}
	if err := c.UserAccount.Validate("USER_ACCOUNT_GRPC"); err != nil {
		return err
	}
	if err := c.GroupChat.Validate("GROUP_CHAT_GRPC"); err != nil {
		return err
	}
	if err := c.Media.Validate("MEDIA_GRPC"); err != nil {
		return err
	}
	if err := c.UserDeviceCache.Validate("USER_DEVICE_CACHE_GRPC"); err != nil {
		return err
	}
	return nil
}
