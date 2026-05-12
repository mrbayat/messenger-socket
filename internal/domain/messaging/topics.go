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

	// TopicUserBlockingEvents carries block / unblock notifications.
	// One topic, multiple action variants — see Action* constants
	// below. The receiving user's personal room is the fan-out
	// target so the affected client refreshes its state.
	TopicUserBlockingEvents = "user-blocking-events"

	// TopicUserAccountSettingsUpdated carries account-level changes
	// (display profile, avatar, etc.). Two action variants today —
	// see Action* constants below. The fan-out target differs per
	// action: profile change is self-targeted; picture change fans
	// out to every contact so their UI refreshes the avatar.
	TopicUserAccountSettingsUpdated = "user-account-settings-updated"

	// TopicConversationUpdated carries conversation-level state
	// changes (archive flag, pin flag, group metadata, group avatar).
	// Four action variants today — two emit socket events now, two
	// are wire-validated stubs deferred to a future phase. Inbound
	// JSON casing is intentionally mixed (camelCase for the chat
	// flags, snake_case for the group metadata variants) — the
	// producer's contract.
	TopicConversationUpdated = "conversation_updated"

	// TopicDirectChatEvents carries direct-chat lifecycle events:
	// a user clearing a chat (single-user emit) and messages being
	// deleted from a chat (bulk fan-out to every recipient listed
	// in the payload). The recipient list is in the message itself
	// — no participant-lookup service call needed.
	TopicDirectChatEvents = "direct-chat-events"

	// TopicGroupMembershipChanged carries group-membership lifecycle
	// events. Four action variants share one inbound shape
	// ({userIds, groupId}); two of them are dual-target — they
	// broadcast separately to the affected users' personal rooms
	// AND to the group room itself, each with a distinct event name
	// and payload shape.
	TopicGroupMembershipChanged = "group-membership-changed"

	// TopicGroupChatEvents carries group-chat lifecycle events.
	// Three action variants today — one parse-only stub
	// (messages_deleted; realtime sync deferred) and two emit
	// variants (group_cleared, message_fully_read). The
	// message_fully_read variant applies a groupId → chatId
	// vocabulary rename on outbound, matching conversation_updated.
	TopicGroupChatEvents = "group-chat-events"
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

	// GroupUserBlockingSocket is the group consuming
	// TopicUserBlockingEvents for socket fan-out (block/unblock UI
	// updates to the affected user).
	GroupUserBlockingSocket = "user-blocking-socket-group"

	// GroupUserAccountSettingsSocket is the group consuming
	// TopicUserAccountSettingsUpdated for socket fan-out (profile
	// or avatar change UI refresh on self and/or contacts).
	GroupUserAccountSettingsSocket = "user-account-settings-socket-group"

	// GroupConversationSocket is the group consuming
	// TopicConversationUpdated for socket fan-out (archive/pin
	// flags now; group metadata in a future phase).
	GroupConversationSocket = "conversation_updated-socket-group"

	// GroupDirectChatSocket is the group consuming
	// TopicDirectChatEvents for socket fan-out (clear-chat and
	// message-deletion UI refresh on the affected users).
	GroupDirectChatSocket = "direct-chat-events-socket-group"

	// GroupGroupMembershipSocket is the group consuming
	// TopicGroupMembershipChanged for socket fan-out (membership
	// add/remove/leave/create across user personal rooms and the
	// group room).
	GroupGroupMembershipSocket = "group-membership-changed-socket-group"

	// GroupGroupChatSocket is the group consuming
	// TopicGroupChatEvents for socket fan-out (group-clear and
	// fully-read receipts).
	GroupGroupChatSocket = "group-chat-events-socket-group"
)

// Envelope action discriminators. Used when a single topic carries
// multiple message variants — the handler peeks the envelope's
// Action field (after decoding with json.RawMessage as the data
// placeholder) and dispatches to the matching concrete payload type.
const (
	// ActionUserBlocked / ActionUserUnblocked discriminate the two
	// variants of TopicUserBlockingEvents. Values are case-sensitive
	// and match the producer's contract bit-for-bit.
	ActionUserBlocked   = "UserBlocked"
	ActionUserUnblocked = "UserUnblocked"

	// ActionUserProfileUpdated / ActionUserProfilePictureUpdated
	// discriminate the two variants of
	// TopicUserAccountSettingsUpdated. Both variants currently share
	// the same data shape (UserAccountSettingsData) — only the
	// fan-out target differs (self vs contacts).
	ActionUserProfileUpdated        = "UserProfileUpdated"
	ActionUserProfilePictureUpdated = "UserProfilePictureUpdated"

	// ActionArchiveChanged / ActionPinChanged / ActionGroupEdited /
	// ActionGroupProfilePictureUpdated discriminate the four
	// variants of TopicConversationUpdated. Values are literal,
	// case-sensitive, and preserve the producer's mixed-style
	// formatting (snake_case for the first three, dot-and-hyphen
	// for the last). Do NOT normalise.
	ActionArchiveChanged             = "archive_changed"
	ActionPinChanged                 = "pin_changed"
	ActionGroupEdited                = "group_edited"
	ActionGroupProfilePictureUpdated = "group.profile-picture.updated"

	// ActionChatDeleted / ActionMessagesDeleted discriminate the
	// two variants of TopicDirectChatEvents. The first is a
	// single-user emit; the second is a bulk fan-out whose
	// recipient list is carried directly in the payload.
	ActionChatDeleted     = "chat_deleted"
	ActionMessagesDeleted = "messages_deleted"

	// ActionMembershipRemoved / Leaved / Added / Created
	// discriminate the four variants of
	// TopicGroupMembershipChanged. Removed and Leaved are
	// dual-target (per-user + group-room emit); Added and Created
	// are per-user only. All four share the same inbound shape
	// (GroupMembershipChangedData).
	ActionMembershipRemoved = "membership_removed"
	ActionMembershipLeaved  = "membership_leaved"
	ActionMembershipAdded   = "membership_added"
	ActionMembershipCreated = "membership_created"

	// ActionGroupMessagesDeleted / ActionGroupCleared /
	// ActionMessageFullyRead discriminate the three variants of
	// TopicGroupChatEvents. The first is a parse-only stub in this
	// phase (realtime sync deferred); the latter two emit socket
	// events.
	//
	// ActionGroupMessagesDeleted shares its wire value
	// ("messages_deleted") with ActionMessagesDeleted on
	// TopicDirectChatEvents — same producer convention, different
	// topic scope. Each consumer keeps its own constant.
	ActionGroupMessagesDeleted = "messages_deleted"
	ActionGroupCleared         = "group_cleared"
	ActionMessageFullyRead     = "message_fully_read"
)

// Scope discriminators carried in inbound payloads (currently the
// group-chat messages_deleted action). The handler branches on
// these to pick its fan-out path.
const (
	// ScopeForMe means "delete only for this user" — single-user
	// emit to userIds[0]'s personal room.
	ScopeForMe = "for_me"

	// ScopeForEveryone means "delete for every group member" —
	// recipient list resolved server-side via UserGroupsService,
	// then batch-broadcast to each member's personal room.
	ScopeForEveryone = "for_everyone"
)
