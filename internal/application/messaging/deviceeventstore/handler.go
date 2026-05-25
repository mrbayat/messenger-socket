// Package deviceeventstore is the application-layer Kafka consumer
// handler for Phase 2 of the device-event substrate. It reads from
// the device-event-store topic and writes each message to the
// Cassandra device_events table via the domain repository.
//
// Pure persistence path — the consumer NEVER:
//
//   - emits to a Socket.IO room (that's the dispatcher's job; the
//     dispatcher emits BEFORE this consumer ever sees the message);
//   - reaches into Redis (the substrate's INCR layer is upstream of
//     Kafka publish);
//   - executes business logic on the payload (the payload is opaque
//     bytes carrying an E2EE ciphertext; this layer never decrypts,
//     inspects, or transforms).
//
// All it does: parse the Kafka message, build the Cassandra entity,
// call Repository.SaveDeviceEvent, log the outcome.
//
// COMMIT/RETRY POLICY: the project's ConsumerRunner commits offsets
// regardless of handler return value (skip-on-error; see runner.go
// TODO(reliability) for DLQ deferral). That means:
//
//   - Malformed messages — log + return nil. Offset commits; nothing
//     to do (redelivering garbage forever isn't useful).
//   - Cassandra insert failures — log + return error. Offset STILL
//     commits under the current runner convention, so the row is
//     effectively dropped. This matches the runner's
//     "skip-failures-until-DLQ-exists" policy uniformly across all
//     handlers. When the DLQ infrastructure lands (runner TODO),
//     failed inserts will divert to it for offline triage.
//
// The DLQ-vs-redelivery tradeoff vs the TypeScript spec: the spec
// assumes Kafka redelivery handles transient Cassandra blips. This
// Go runner doesn't redeliver on handler error; it commits and
// moves on. The behavior is intentional at the runner level (the
// project chose skip-on-error to avoid one bad message wedging a
// partition). The DLQ will be the unified retry mechanism when it
// lands — uniformly for every handler, not specially for this one.
package deviceeventstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"socket-gateway-service/internal/domain/deviceeventstore"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/pkg/logger"
)

// Handler implements port.TopicHandler for the device-event-store
// topic. Single dependency: the repository. Stateless beyond that.
type Handler struct {
	repository deviceeventstore.Repository
}

// NewHandler wires the handler.
func NewHandler(repository deviceeventstore.Repository) *Handler {
	return &Handler{repository: repository}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicDeviceEventStore }

// Handle processes one Kafka message:
//
//  1. JSON-decode into deviceeventstore.Message.
//  2. Validate required fields. Malformed → log + return nil
//     (don't surface as error; runner would skip-and-move-on
//     anyway, and a nil return makes the "garbage, intentionally
//     dropped" outcome explicit in logs).
//  3. Build Cassandra Entity from Message (Payload string → []byte;
//     CreatedAt string → time.Time).
//  4. Insert via repository.
//  5. Repository error → log + return error (runner logs but
//     commits offset under current policy; future DLQ catches this).
//
// CIPHERTEXT NEVER LOGGED. Logs carry routing/identification
// fields only (deviceID, deviceSeq, eventType) — the payload bytes
// are opaque to this layer and absent from every log line.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	var msg deviceeventstore.Message
	if err := json.Unmarshal(value, &msg); err != nil {
		// Malformed JSON — log + skip. Returning nil here makes
		// the "intentionally dropped garbage" outcome explicit; the
		// runner would commit-and-skip either way, but a nil return
		// keeps the runner's error-log noise focused on genuine
		// failures.
		logger.Warn("device event store: malformed message; skipping",
			"category", "KAFKA",
			"subCategory", "DEVICE_EVENT_STORE_CONSUMER",
			"error", err.Error(),
		)
		return nil
	}

	if err := validateMessage(msg); err != nil {
		logger.Warn("device event store: invalid message; skipping",
			"category", "KAFKA",
			"subCategory", "DEVICE_EVENT_STORE_CONSUMER",
			"error", err.Error(),
		)
		return nil
	}

	createdAt, err := time.Parse(time.RFC3339Nano, msg.CreatedAt)
	if err != nil {
		// Wire contract specifies RFC 3339; producer enforces it.
		// A failure here is a producer-side bug. Log + skip
		// (defensive — never wedge the partition on a producer
		// regression).
		logger.Warn("device event store: invalid createdAt; skipping",
			"category", "KAFKA",
			"subCategory", "DEVICE_EVENT_STORE_CONSUMER",
			"deviceId", msg.DeviceID,
			"deviceSeq", msg.DeviceSeq,
			"createdAt", msg.CreatedAt,
			"error", err.Error(),
		)
		return nil
	}

	entity := deviceeventstore.Entity{
		DeviceID:  msg.DeviceID,
		UserID:    msg.UserID,
		DeviceSeq: msg.DeviceSeq,
		EventType: msg.EventType,
		// The Kafka Payload is the JSON-serialized internal
		// substrate payload as a string. Cassandra stores it as
		// BLOB. UTF-8 encoding is implicit (the string is already
		// JSON; JSON is UTF-8).
		Payload:   []byte(msg.Payload),
		CreatedAt: createdAt,
	}

	if err := h.repository.SaveDeviceEvent(ctx, entity); err != nil {
		// Insert failed — could be a transient Cassandra blip or a
		// schema/connectivity issue. Return error so the runner
		// logs it (current policy: commits offset and moves on).
		// Future DLQ infrastructure (per runner.go TODO) will
		// divert messages whose handler returned error.
		return fmt.Errorf("device event store: save failed: %w", err)
	}

	logger.Debug("device event persisted",
		"category", "KAFKA",
		"subCategory", "DEVICE_EVENT_STORE_CONSUMER",
		"deviceId", msg.DeviceID,
		"deviceSeq", msg.DeviceSeq,
		"eventType", msg.EventType,
		// payload NEVER logged (carries E2EE ciphertext)
	)
	return nil
}

// validateMessage checks the required fields are present + typed
// sanely. Errors here are categorically producer bugs — a Phase 2
// publisher should never write a message that fails this check.
// Defensive against future-producer regressions.
func validateMessage(m deviceeventstore.Message) error {
	if m.DeviceID == "" {
		return errors.New("deviceId: required")
	}
	if m.UserID == "" {
		return errors.New("userId: required")
	}
	if m.DeviceSeq <= 0 {
		return errors.New("deviceSeq: must be positive")
	}
	if m.EventType == "" {
		return errors.New("eventType: required")
	}
	if m.Payload == "" {
		return errors.New("payload: required")
	}
	if m.CreatedAt == "" {
		return errors.New("createdAt: required")
	}
	return nil
}
