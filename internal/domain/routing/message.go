package routing

import "time"

// Recipient names a delivery target by identity — a whole user (all their
// sessions) or a specific device of that user. It carries no transport
// knowledge; the resolver turns it into concrete RoutingTargets.
type Recipient struct {
	UserID UserID
	// DeviceID optionally narrows delivery to one device's sessions. Empty
	// means every session of the user.
	DeviceID DeviceID
}

// TargetsDevice reports whether this recipient is scoped to one device.
func (r Recipient) TargetsDevice() bool { return r.DeviceID != "" }

// OutboundMessage is the unit handed to the MessageRouter. Payload is an
// opaque, already-serialized application frame — the router never inspects
// it. MessageID drives edge dedup (at-most-once client emit).
type OutboundMessage struct {
	MessageID  string
	Payload    []byte
	Recipients []Recipient
	CreatedAt  time.Time
	TraceID    string
	// Event is the logical event name inside Payload, used only to label
	// delivery telemetry. Empty means unknown: the destination derives it
	// from Payload.
	Event string
}

// Validate enforces the minimum contract for routing.
func (m OutboundMessage) Validate() error {
	if m.MessageID == "" {
		return ErrEmptyMessageID
	}
	if len(m.Recipients) == 0 {
		return ErrNoRecipients
	}
	return nil
}
