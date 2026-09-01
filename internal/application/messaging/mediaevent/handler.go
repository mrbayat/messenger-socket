// Package mediaevent is the application-layer handler for Media Service
// lifecycle events published on NATS (subject wildcard media.events.>).
//
// Default behaviour is log-only: decode JSON, require a non-empty type,
// structured-log via the process OpenTelemetry slog pipeline. Unknown
// types are accepted so a new media event never needs a gateway change
// to be observed.
//
// Exception: producer.quality.degraded and producer.quality.recovered
// are translated to a domain quality status and delegated to
// call.PeerConnectionQualityFanOut (CALL_PEER_CONNECTION_QUALITY).
// This package does not list members or emit sockets — that lives in
// the application service. This is not a general NATS→Socket bridge.
//
// Onion: depends on the injected subject string and the fan-out port.
// nats.go types never reach this package.
package mediaevent

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/matfagroup/otelkit/logkit"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/call"
)

const component = "media-events"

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

// Handler implements port.SubjectHandler for media lifecycle events.
type Handler struct {
	subject Subject
	quality call.PeerConnectionQualityFanOut
}

// NewHandler wires the handler from its injected subject and the
// quality fan-out port.
func NewHandler(subject Subject, quality call.PeerConnectionQualityFanOut) *Handler {
	return &Handler{subject: subject, quality: quality}
}

// Subject returns the (usually wildcard) NATS subject this handler
// consumes.
func (h *Handler) Subject() string { return string(h.subject) }

// Handle decodes one NATS payload and logs it. Decode failures return
// an error so the runner records them; empty type is a warning and
// still returns nil (the message is otherwise well-formed JSON).
// Quality events are delegated to PeerConnectionQualityFanOut after
// the log; that path is best-effort and Handle still returns nil.
func (h *Handler) Handle(ctx context.Context, subject string, value []byte) error {
	var evt Event
	if err := json.Unmarshal(value, &evt); err != nil {
		logkit.Error(ctx, "failed to decode NATS media event", err,
			slog.String("subject", subject),
			logkit.Component(component),
		)
		return fmt.Errorf("failed to decode NATS media event: %w", err)
	}

	fmt.Println("mediaevent>>>>", evt)
	if evt.Type == "" {
		slog.WarnContext(ctx, "NATS media event has empty type",
			slog.String("subject", subject),
			slog.Time("event.timestamp", evt.Timestamp),
			slog.String("event.room_id", evt.RoomID),
			slog.String("event.device_id", evt.DeviceID),
			slog.Any("event.payload", evt.Payload),
			logkit.Component(component),
		)
		return nil
	}

	slog.InfoContext(ctx, "NATS media event received",
		slog.String("subject", subject),
		slog.String("event.type", evt.Type),
		slog.Time("event.timestamp", evt.Timestamp),
		slog.String("event.room_id", evt.RoomID),
		slog.String("event.device_id", evt.DeviceID),
		slog.Any("event.payload", evt.Payload),
		logkit.Component(component),
	)

	if quality, ok := qualityStatus(evt.Type); ok {
		h.quality.FanOut(ctx, evt.RoomID, evt.DeviceID, quality)
	}
	return nil
}

func qualityStatus(eventType string) (call.PeerConnectionQuality, bool) {
	switch eventType {
	case natsProducerQualityDegraded:
		return call.PeerConnectionQualityPoor, true
	case natsProducerQualityRecovered:
		return call.PeerConnectionQualityGood, true
	default:
		return "", false
	}
}

var _ port.SubjectHandler = (*Handler)(nil)
