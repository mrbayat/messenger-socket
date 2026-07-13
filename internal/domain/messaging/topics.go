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

	// TopicGroupMembershipChanged carries group-membership lifecycle
	// events. Four action variants share one inbound shape
	// ({userIds, groupId}); two of them are dual-target — they
	// broadcast separately to the affected users' personal rooms
	// AND to the group room itself, each with a distinct event name
	// and payload shape.
	TopicGroupMembershipChanged = "group-membership-changed"

	// TopicUserPresence carries per-user presence transitions
	// (ONLINE / OFFLINE) emitted by the presence service. The
	// gateway consumes this topic to drive future presence-broadcast
	// fan-out to the user's subscribed contacts; today the consumer
	// is a logging-only stub (see internal/application/messaging/
	// userpresence) with the broadcast slot reserved by TODOs.
	TopicUserPresence = "user-presence"

	// TopicUserContactsPopulate carries cache-warmup requests for the
	// per-user contacts cache. Emitted by the gateway's IDENTIFY
	// cache-warmup bootstrap when the contacts cache is missing for
	// the connecting user; the consumer (owner service) rebuilds the
	// Redis cache from the source of truth. One action variant —
	// see ActionPopulateContactsCache.
	TopicUserContactsPopulate = "user-contacts-populate"

	// TopicGroupChatEvents carries group-chat lifecycle events.
	// Three action variants today — one parse-only stub
	// (messages_deleted; realtime sync deferred) and two emit
	// variants (group_cleared, message_fully_read). The
	// message_fully_read variant applies a groupId → chatId
	// vocabulary rename on outbound.
	TopicGroupChatEvents = "group-chat-events"

	// TopicDeviceEventStore is the Phase 2 device-event substrate
	// persistence pipeline. The EventDispatcher publishes one
	// message per device per dispatched event with key=deviceId
	// (partition affinity = ordered per-device consumption); the
	// in-process consumer (internal/application/messaging/
	// deviceeventstore) reads and writes to the Cassandra
	// device_events table. Same-process producer + consumer keeps
	// the persistence path operationally simple.
	TopicDeviceEventStore = "device-event-store"

	// TopicSendNotification carries cross-service push-notification
	// requests. The consumer
	// (internal/application/messaging/sendnotification) fans the
	// notification out to each target user via the configured
	// NotificationProvider (placeholder today; FCM/APNS later).
	//
	// =================================================================
	//  DELIBERATE ENVELOPE DEPARTURE — see
	//  internal/domain/notification/event.go for the full rationale.
	// =================================================================
	// Unlike every OTHER topic this gateway consumes, the body on
	// this topic is NOT a messaging.KafkaEnvelope[T]. It is the
	// notification.NotificationEventData struct directly. The
	// consumer calls json.Unmarshal into the DTO without unwrapping
	// any envelope; the publisher
	// (internal/application/service/notificationpublisher) marshals
	// from the DTO directly. Both ends honour the same raw shape;
	// changing one without the other breaks the wire contract.
	TopicSendNotification = "send-notification"

	// TopicUserSessionsLogoutRequested carries advisory "log these
	// device sessions out NOW" notifications produced by the auth /
	// session-management service whenever a user (or an admin) has
	// initiated a logout for one or more of a user's specific
	// devices. Triggers per-device SESSION_LOGOUT socket emits to
	// each listed device's UserDevice room; the client decides what
	// to do with the signal (clear local state, navigate to login,
	// etc.).
	//
	// EPHEMERAL semantics — explicitly NOT a device-event substrate
	// message. The consumer (internal/application/messaging/
	// usersessionslogoutrequested) does per-device EmitToRoom and
	// nothing more. No persistence, no device_seq, no replay. If a
	// session is offline at delivery the nudge is dropped; the
	// client should treat the absence of the signal as nothing-to-
	// do and rely on its own session-validity checks on reconnect.
	//
	// Multi-device fanout: ONE inbound event → N outbound emits
	// (one per device in the payload's devices array). Per-device
	// failure is isolated inside the handler — one device's emit
	// error logs + continues to the next.
	TopicUserSessionsLogoutRequested = "user.sessions.logout_requested"

	// TopicUserDevicesChanged carries advisory "this user's device
	// list changed; clients should refresh" notifications produced
	// by the signal-keys-service whenever a device is registered,
	// renamed, or removed for a user.
	//
	// EPHEMERAL semantics — explicitly NOT a device-event substrate
	// message. The consumer (internal/application/messaging/
	// userdeviceschanged) emits a transient USER_DEVICES_CHANGED
	// socket nudge to the user's UserPersonal room (every
	// connected session of the user). No persistence, no
	// device_seq, no replay. If a session is offline at delivery
	// the nudge is dropped; the client refreshes its device list
	// on its next reconnect anyway.
	//
	// Payload is the minimal {userId} — the client follows up with
	// GET_MY_DEVICES (or similar) to fetch the new list. The nudge
	// is a trigger, not a data transfer.
	TopicUserDevicesChanged = "user.devices.changed"

	// TopicKeyBundleOPKLow carries advisory low-one-time-prekey
	// notifications produced by the signal-keys-service when a
	// device's OPK inventory crosses the replenishment threshold.
	//
	// EPHEMERAL semantics — explicitly NOT a device-event substrate
	// message. The consumer (internal/application/messaging/
	// keybundleopklow) emits a transient socket nudge to the target
	// device's UserDevice room and does no persistence, no
	// device_seq allocation, no replay-pipeline interaction. If the
	// device is offline the nudge is dropped; the device will
	// re-trigger the producer the next time it consumes an OPK.
	//
	// Action discriminators are intentionally not defined for this
	// topic: it carries a single message variant ({userId, deviceId}).
	// If a future variant lands, add it as a sibling action constant
	// the same way other topics do.
	TopicKeyBundleOPKLow = "key_bundle.opk.low"

	// TopicUserProfilePictureEvents carries notifications that a user
	// changed their profile picture. Two action variants today —
	// profile_picture.uploaded and profile_picture.deleted (see the
	// Action* constants below) — both sharing the same inbound shape
	// ({userId}). Phase 1 is consume-and-log only: the consumer
	// deserialises the envelope and logs the event; downstream
	// fan-out / side effects are deferred to a later phase.
	TopicUserProfilePictureEvents = "user.profile-picture.events"

	// TopicMessageDeliveryMiss is the directed-routing miss hand-off
	// to the durable/offline path. The gateway publishes one JSON
	// DeliveryMiss record per unroutable/undeliverable real-time
	// attempt (store-and-forward + push live elsewhere).
	TopicMessageDeliveryMiss = "message.delivery.miss"
)

// Consumer-group identifiers are NOT defined here. The gateway uses
// a single consumer group for every topic, sourced from
// KAFKA_CONSUMER_GROUP via config.KafkaConfig.ConsumerGroup. One
// Sarama consumer-group session subscribes to the union of every
// registered handler's Topic(); messages are routed by topic name
// inside the runner.
//
// If a future requirement needs per-handler groups (e.g., to
// isolate slow handlers in their own rebalance lane), reintroduce
// the per-group constants AND a Group() method on TopicHandler
// then. Today the single-group shape matches the deployment model.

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

	// ActionUserProfileUpdated is the sole variant of
	// TopicUserAccountSettingsUpdated handled today: a self-targeted
	// profile update carrying UserAccountSettingsData. (Profile-picture
	// changes are handled on the dedicated TopicUserProfilePictureEvents
	// consumer, not here.)
	ActionUserProfileUpdated = "UserProfileUpdated"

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
	ActionGroupMessagesDeleted = "messages_deleted"
	ActionGroupCleared         = "group_cleared"
	ActionMessageFullyRead     = "message_fully_read"

	// ActionUserBlockedPopulate is the cache-warmup-request action on
	// TopicUserBlockingEvents. Distinct from ActionUserBlocked
	// (which announces an actual block-graph change): "populate"
	// asks the owner service to rebuild the per-user block-list
	// Redis cache because the gateway found it missing at IDENTIFY.
	ActionUserBlockedPopulate = "user-blocked-populate"

	// ActionPopulateContactsCache is the cache-warmup-request action
	// on TopicUserContactsPopulate. The owner service rebuilds the
	// per-user contacts Redis cache when the gateway reports it
	// missing at IDENTIFY.
	ActionPopulateContactsCache = "populate-contacts-cache"

	// ActionUserPresenceUpdate is the only action discriminator on
	// TopicUserPresence today. A single-action topic still gets a
	// named constant so the handler's switch is symmetrical with
	// the other consumers (and so a future second action lands as
	// an additive change here, not a string-literal rewrite).
	ActionUserPresenceUpdate = "user-presence-update"

	// ActionUserDevicesChanged is the only action discriminator on
	// TopicUserDevicesChanged today. Same single-action symmetry
	// as ActionUserPresenceUpdate — declared here so a future
	// second action variant is an additive change rather than a
	// string-literal rewrite.
	ActionUserDevicesChanged = "user-devices-changed"

	// ActionUserSessionsLogoutRequested is the only action
	// discriminator on TopicUserSessionsLogoutRequested today.
	// Declared for single-action symmetry with the other
	// single-variant topics; the handler doesn't switch on it.
	ActionUserSessionsLogoutRequested = "logout-requested"

	// ActionProfilePictureUploaded / ActionProfilePictureDeleted
	// discriminate the two variants of TopicUserProfilePictureEvents.
	// Both share the same inbound shape (ProfilePictureEventData);
	// the handler switches on the action to log the correct intent
	// (upload vs delete). Values are case-sensitive and match the
	// producer's contract bit-for-bit.
	ActionProfilePictureUploaded = "profile_picture.uploaded"
	ActionProfilePictureDeleted  = "profile_picture.deleted"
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
