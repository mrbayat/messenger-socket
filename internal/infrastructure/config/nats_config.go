package config

import (
	"strconv"
	"strings"
)

// NATSConfig describes the NATS cluster endpoints, client identity,
// optional credentials, reconnect/ping knobs, presence/media subjects,
// and the shared consumer queue group for inbound SubjectHandlers.
// URLs are accepted as a comma-separated string in env and decoded by
// Viper into a slice (same pattern as KAFKA_BROKERS).
type NATSConfig struct {
	URL        []string `mapstructure:"NATS_URL"`
	ClientName string   `mapstructure:"NATS_CLIENT_NAME"`

	User     string `mapstructure:"NATS_USER"`
	Password string `mapstructure:"NATS_PASSWORD"`
	Token    string `mapstructure:"NATS_TOKEN"`

	ConnectTimeoutSec int `mapstructure:"NATS_CONNECT_TIMEOUT_SEC"`
	ReconnectWaitSec  int `mapstructure:"NATS_RECONNECT_WAIT_SEC"`
	MaxReconnects     int `mapstructure:"NATS_MAX_RECONNECTS"`
	PingIntervalSec   int `mapstructure:"NATS_PING_INTERVAL_SEC"`

	// ConsumerQueueGroup is the shared NATS queue-group name used by
	// the ConsumerRunner for every SubjectHandler (Kafka consumer-group
	// analogue — multi-instance gateways load-balance each subject).
	ConsumerQueueGroup string `mapstructure:"NATS_CONSUMER_QUEUE_GROUP"`

	// DeviceHeartbeatSubject is the NATS subject for device presence
	// heartbeats published by the HEARTBEAT use case.
	DeviceHeartbeatSubject string `mapstructure:"NATS_SUBJECT_DEVICE_HEARTBEAT"`

	// DeviceOnlineSubject is the NATS subject for device-online events
	// published at IDENTIFY (connect-time registration).
	DeviceOnlineSubject string `mapstructure:"NATS_SUBJECT_DEVICE_ONLINE"`

	// DeviceOfflineSubject is the NATS subject for device-offline
	// events published on socket disconnect.
	DeviceOfflineSubject string `mapstructure:"NATS_SUBJECT_DEVICE_OFFLINE"`

	// UserPresenceSubject is the NATS subject for per-user presence
	// transitions (ONLINE / OFFLINE) consumed by the userpresence
	// SubjectHandler. Default presence.user.
	UserPresenceSubject string `mapstructure:"NATS_SUBJECT_USER_PRESENCE"`

	// MediaEventSubject is the NATS subject (typically a wildcard) for
	// Media Service lifecycle events consumed by the mediaevent
	// SubjectHandler. Default media.events.>
	MediaEventSubject string `mapstructure:"NATS_MEDIA_EVENT_SUBJECT"`
}

// Validate enforces field presence and ranges. Server reachability is
// verified later by the adapter's health check, not here.
func (c NATSConfig) Validate() error {
	if len(c.URL) == 0 {
		return missingField("NATS_URL")
	}
	for i, u := range c.URL {
		if strings.TrimSpace(u) == "" {
			return invalidValue("NATS_URL", "empty URL at index "+strconv.Itoa(i))
		}
	}
	if c.ClientName == "" {
		return missingField("NATS_CLIENT_NAME")
	}
	if c.ConnectTimeoutSec <= 0 {
		return invalidValue("NATS_CONNECT_TIMEOUT_SEC", "must be > 0")
	}
	if c.ReconnectWaitSec <= 0 {
		return invalidValue("NATS_RECONNECT_WAIT_SEC", "must be > 0")
	}
	// MaxReconnects: -1 = infinite (nats.go convention); 0+ = finite attempts.
	if c.MaxReconnects < -1 {
		return invalidValue("NATS_MAX_RECONNECTS", "must be >= -1 (-1 = infinite)")
	}
	if c.PingIntervalSec <= 0 {
		return invalidValue("NATS_PING_INTERVAL_SEC", "must be > 0")
	}
	if strings.TrimSpace(c.ConsumerQueueGroup) == "" {
		return missingField("NATS_CONSUMER_QUEUE_GROUP")
	}
	if strings.TrimSpace(c.DeviceHeartbeatSubject) == "" {
		return missingField("NATS_SUBJECT_DEVICE_HEARTBEAT")
	}
	if strings.TrimSpace(c.DeviceOnlineSubject) == "" {
		return missingField("NATS_SUBJECT_DEVICE_ONLINE")
	}
	if strings.TrimSpace(c.DeviceOfflineSubject) == "" {
		return missingField("NATS_SUBJECT_DEVICE_OFFLINE")
	}
	if strings.TrimSpace(c.UserPresenceSubject) == "" {
		return missingField("NATS_SUBJECT_USER_PRESENCE")
	}
	if strings.TrimSpace(c.MediaEventSubject) == "" {
		return missingField("NATS_MEDIA_EVENT_SUBJECT")
	}
	// User/password are optional as a pair: both empty (no auth) or both set.
	// Token is an alternative auth mode; mixing token with user/password is
	// rejected so the adapter has a single unambiguous credential source.
	hasUser := c.User != ""
	hasPassword := c.Password != ""
	if hasUser != hasPassword {
		return invalidValue("NATS_USER/NATS_PASSWORD",
			"both must be set to enable user auth, or both empty to disable")
	}
	if c.Token != "" && hasUser {
		return invalidValue("NATS_TOKEN",
			"cannot be combined with NATS_USER/NATS_PASSWORD; pick one auth mode")
	}
	return nil
}
