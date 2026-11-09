package messagestate

// ChatState is one chat as seen by one user, as message-state-service
// reports it. The gateway does not interpret the ids beyond ordering
// them; their meaning is owned by message-state-service.
//
// Peer* is how far the other participant got with MY messages (ticks).
// My* is how far my own devices got with messages sent TO me. An empty
// id means that cursor has never moved. PinnedMsgIDs are the messages
// currently pinned in the chat; empty / nil means nothing is pinned.
// Locked / Archived / Pinned are this user's list flags for the chat
// itself (pinning the chat is not the same as pinning a message).
type ChatState struct {
	ChatID             string
	PeerSeenMsgID      string
	PeerDeliveredMsgID string
	MySeenMsgID        string
	MyDeliveredMsgID   string
	UnreadCount        int64
	PinnedMsgIDs       []string
	Locked             bool
	Archived           bool
	Pinned             bool
}

// ChatStatesPage is one GetChatStates answer.
//
// NextUpdatedAfterMs is an opaque token: hand it back unchanged on the
// next delta read. It is not a client clock and must not be compared
// with one; the server deliberately places it behind its own clock.
// Zero is a valid token and means "read everything".
type ChatStatesPage struct {
	States             []ChatState
	NextUpdatedAfterMs int64
}
