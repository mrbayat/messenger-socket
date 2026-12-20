package userprofilepictureevents

import (
	"context"
	"time"
)

// ProfilePictureEvent is the decoded, transport-agnostic view of a
// single profile-picture event the consumer hands to the inner
// use-case. It deliberately carries only the fields the use-case
// needs (id, userId, timestamp) — not the raw Kafka envelope — so
// the use-case stays decoupled from the wire contract and from the
// generic envelope type.
type ProfilePictureEvent struct {
	// EventID is the envelope's `id` — the producer's unique id for
	// this event, useful for idempotency / correlation in later
	// phases and included in this phase's logs.
	EventID string

	// UserID is the user whose profile picture changed.
	UserID string

	// FileID is the avatar object's id in file-manager, used for log
	// correlation only. Empty on legacy events (the previous producer
	// sent only userId), so implementations must not require it.
	FileID string

	// Timestamp is the envelope's `timestamp` — when the producer
	// emitted the event.
	Timestamp time.Time
}

// ProfilePictureEventHandler is the inner use-case the Kafka
// consumer delegates to, one call per decoded message. It is the
// seam that keeps real business logic out of the infrastructure
// consumer: the consumer owns deserialisation + action branching,
// this interface owns "what to do" for each action.
//
// Phase 1 ships a logging-only implementation (LoggingHandler).
// Later phases swap in a richer implementation (DB writes,
// notifications, fan-out) WITHOUT touching the consumer loop — the
// consumer depends on this interface, never on a concrete impl
// (Dependency Inversion). The interface is intentionally minimal
// (Interface Segregation): exactly the two actions the topic
// carries.
type ProfilePictureEventHandler interface {
	// OnUploaded handles a profile_picture.uploaded event.
	OnUploaded(ctx context.Context, evt ProfilePictureEvent) error

	// OnDeleted handles a profile_picture.deleted event.
	OnDeleted(ctx context.Context, evt ProfilePictureEvent) error
}
