package mediaevent

import "time"

// NATS event-type discriminators this handler translates to a domain
// quality status; every other type is log-only.
const (
	natsProducerQualityDegraded  = "producer.quality.degraded"
	natsProducerQualityRecovered = "producer.quality.recovered"
)

// Subject is the NATS subject this handler consumes. Injected from
// NATS_MEDIA_EVENT_SUBJECT so the package never imports config.
type Subject string

// Event is the inbound Media Service lifecycle envelope. Payload is
// left untyped so future event shapes pass through without a gateway
// schema change.
type Event struct {
	Type      string         `json:"type"`
	Timestamp time.Time      `json:"timestamp"`
	RoomID    string         `json:"roomId,omitempty"`
	DeviceID  string         `json:"deviceId,omitempty"`
	Payload   map[string]any `json:"payload"`
}
