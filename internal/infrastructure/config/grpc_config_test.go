package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func validServiceConfig() GRPCServiceConfig {
	return GRPCServiceConfig{
		Host:             "localhost",
		Port:             8080,
		APIKey:           "", // empty allowed (dev/insecure)
		Timeout:          5 * time.Second,
		KeepaliveTime:    30 * time.Second,
		KeepaliveTimeout: 10 * time.Second,
		Insecure:         true,
		Retry:            validRetryPolicy(),
		Breaker:          validBreakerPolicy(),
	}
}

func TestGRPCServiceConfig_Address(t *testing.T) {
	c := GRPCServiceConfig{Host: "example.com", Port: 9090}
	assert.Equal(t, "example.com:9090", c.Address())
}

func TestGRPCServiceConfig_Validate_Valid(t *testing.T) {
	require.NoError(t, validServiceConfig().Validate("MEDIA_GRPC"))
}

func TestGRPCServiceConfig_Validate_Invalid(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*GRPCServiceConfig)
		wantErr error
	}{
		{"empty host", func(c *GRPCServiceConfig) { c.Host = "" }, ErrMissingField},
		{"port zero", func(c *GRPCServiceConfig) { c.Port = 0 }, ErrInvalidValue},
		{"port too high", func(c *GRPCServiceConfig) { c.Port = 70000 }, ErrInvalidValue},
		{"timeout <= 0", func(c *GRPCServiceConfig) { c.Timeout = 0 }, ErrInvalidValue},
		{"keepalive time <= 0", func(c *GRPCServiceConfig) { c.KeepaliveTime = 0 }, ErrInvalidValue},
		{"keepalive timeout <= 0", func(c *GRPCServiceConfig) { c.KeepaliveTimeout = 0 }, ErrInvalidValue},
		{"keepalive timeout >= keepalive time", func(c *GRPCServiceConfig) {
			c.KeepaliveTimeout = c.KeepaliveTime
		}, ErrInvalidValue},
		{"invalid retry policy propagates", func(c *GRPCServiceConfig) {
			c.Retry.MaxAttempts = 0
		}, ErrInvalidValue},
		{"invalid breaker policy propagates", func(c *GRPCServiceConfig) {
			c.Breaker.FailureThreshold = 0
		}, ErrInvalidValue},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := validServiceConfig()
			tc.mutate(&c)
			err := c.Validate("MEDIA_GRPC")
			require.Error(t, err)
			assert.ErrorIs(t, err, tc.wantErr)
		})
	}
}

func TestGRPCConfig_Validate_AggregatesSubConfigs(t *testing.T) {
	valid := validServiceConfig()
	c := GRPCConfig{
		UserPresence:     valid,
		UserAccount:      valid,
		Media:            valid,
		UserDeviceCache:  valid,
		DeviceEventStore: valid,
		MessageState:     valid,
		GroupMessaging:   valid,
		DeviceSync:       valid,
	}
	require.NoError(t, c.Validate())

	// A broken sub-config must surface as an aggregate failure.
	c.Media.Host = ""
	err := c.Validate()
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrMissingField)

	c.Media = valid
	c.DeviceSync.Port = 0
	err = c.Validate()
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrInvalidValue)
	assert.Contains(t, err.Error(), "DEVICE_SYNC_GRPC")
}
