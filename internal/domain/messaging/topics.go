package messaging

// Kafka topic names the gateway consumes from. Centralised here so a
// rename in the cross-service contract is one diff. Format matches
// the producers' contract bit-for-bit.
const (
	// TopicUserContactsUpdated carries server-pushed updates to a
	// user's contact list (typically: a contact was added and the
	// receiving user's clients should sync). Per-user fan-out into
	// the user's personal Socket.IO room.
	TopicUserContactsUpdated = "user-contacts-updated"
)

// Consumer-group identifiers. One group per logical fan-out lane —
// distinct groups consume independently (parallel sessions), handlers
// sharing a group share a session (one subscription, multiple topics).
//
// Group ids are stable and survive deploys; renaming one will replay
// the topic from the configured Offsets.Initial (currently
// OffsetOldest in sarama_config.go) so coordinate with the deploy
// before changing.
const (
	// GroupUserContactsSocket is the group consuming
	// TopicUserContactsUpdated for the purpose of pushing the update
	// to the receiving user's connected sockets. A different
	// downstream service (e.g., a search-index updater) would use a
	// different group name and consume the same topic independently.
	GroupUserContactsSocket = "user-contacts-socket-group"
)
