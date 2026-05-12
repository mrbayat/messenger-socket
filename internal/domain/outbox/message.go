// Package outbox holds the domain types for the transactional outbox
// pattern. Pure Go — no infrastructure imports, no proto types.
//
// The producer side (business code that writes Message rows in the
// same SQL transaction as the business state) is not in this package;
// it lives at the call sites that need the outbox guarantee. This
// package is consumed by the outbox processor and its repository.
package outbox

import "github.com/google/uuid"

// Status enumerates the lifecycle states of an outbox row. Values
// must match the CHECK constraint in migrations/001_outbox_messages.sql
// bit-for-bit — any change requires a migration.
type Status string

const (
	// StatusPending is the initial state on insert. Claimable by the
	// processor via FOR UPDATE SKIP LOCKED.
	StatusPending Status = "PENDING"

	// StatusPublished is the terminal happy-path state — the message
	// has been acknowledged by the Kafka broker and committed.
	StatusPublished Status = "PUBLISHED"

	// StatusFailed is the terminal sad-path state — attempts is
	// exhausted. The row is excluded from polling and waits for an
	// operator (or a future DLQ phase) to handle it.
	StatusFailed Status = "FAILED"
)

// Message is the value type for one outbox row. JSON-serialisable
// fields use lowerCamelCase tags in case a future surface emits the
// type directly (operator dashboards, debug endpoints); the
// database driver uses positional column scans rather than tags so
// the JSON tags are advisory only.
type Message struct {
	ID          uuid.UUID `json:"id"`
	AggregateID string    `json:"aggregateId"` // Kafka partition key
	Topic       string    `json:"topic"`
	Payload     []byte    `json:"payload"`  // raw JSONB bytes
	Headers     []byte    `json:"headers"`  // raw JSONB bytes; map of header → value
	Attempts    int       `json:"attempts"`
}
