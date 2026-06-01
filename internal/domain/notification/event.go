// Package notification holds the domain types for the cross-service
// push-notification pipeline: the inbound Kafka contract
// (NotificationEventData), the registry of supported notification
// types, and the validator.
//
// Pure Go — no infrastructure imports. The provider abstraction
// lives next door under internal/application/port; concrete provider
// implementations live under internal/infrastructure/notification.
package notification

import (
	"errors"
	"fmt"
)

// NotificationEventData is the RAW Kafka message body on the
// send-notification topic.
//
// =====================================================================
//  DELIBERATE DEPARTURE FROM THE messaging.KafkaEnvelope[T] CONVENTION
// =====================================================================
//
// Every OTHER Kafka topic this gateway consumes (user-presence,
// user-blocking-events, user.devices.changed, key_bundle.opk.low,
// user.sessions.logout_requested, etc.) wraps the typed payload in
// messaging.KafkaEnvelope[T] — {id, action, data, timestamp,
// metadata} — and the consumer extracts envelope.Data.
//
// THIS TOPIC DOES NOT. The Kafka message body IS NotificationEventData
// directly. NO envelope. NO action discriminator. NO metadata. NO
// timestamp at the framing level.
//
// Rationale: the notification contract is owned by a different
// producer (likely an external or shared notification service) and
// the schema is fixed at the bare {userIds, notificationType,
// payload} shape across the platform. Adding the gateway's envelope
// here would diverge from that contract.
//
// Both ends honour the same raw shape: the Consumer
// (internal/application/messaging/sendnotification) calls
// json.Unmarshal directly into NotificationEventData; the Publisher
// (internal/application/service/notificationpublisher) calls
// json.Marshal directly from NotificationEventData.
//
// If a future requirement forces this topic into the standard
// envelope, change BOTH ends in lock-step (and delete this comment
// — the deviation will be gone).
//
// FIELD SHAPES:
//   - UserIDs: 1+ user IDs to deliver the notification to. The
//     dispatcher fans out per-user with failure isolation.
//   - NotificationType: discriminator used by the registry
//     (notification.IsSupported) and — in future phases — by
//     per-type providers / preferences / channels.
//   - Payload: ARBITRARY JSON, intentionally typed as
//     map[string]interface{} so the consumer is generic across
//     notification types. Per-type schema is the producer/consumer-
//     of-the-notification's contract; the gateway forwards the bytes.
//
// The struct shape (including the `interface{}` spelling, not the
// `any` alias) is fixed by the cross-service contract — match
// character-for-character on both sides of the topic.
type NotificationEventData struct {
	UserIDs          []string               `json:"userIds"`
	NotificationType string                 `json:"notificationType"`
	Payload          map[string]interface{} `json:"payload"`
}

// Validate enforces the three contract invariants every consumer/
// publisher MUST honour before the event reaches the dispatcher:
//
//   - NotificationType non-empty (without it, the registry lookup
//     is meaningless).
//   - UserIDs non-empty + every entry non-empty (no dispatch target
//     means there's nothing to do; an empty entry would be silently
//     skipped at the dispatcher level — fail loudly here instead).
//   - Payload non-nil (downstream providers may need to read keys;
//     a nil map would NPE at the provider boundary).
//
// All-or-nothing: any violation rejects the whole event. The
// handler logs WARN and skips; the consumer never crashes.
func Validate(d *NotificationEventData) error {
	if d == nil {
		return errors.New("notification event is nil")
	}
	if d.NotificationType == "" {
		return errors.New("notificationType is required")
	}
	if len(d.UserIDs) == 0 {
		return errors.New("userIds must contain at least one user")
	}
	for i, u := range d.UserIDs {
		if u == "" {
			return fmt.Errorf("userIds[%d] is empty", i)
		}
	}
	if d.Payload == nil {
		return errors.New("payload is required")
	}
	return nil
}
