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

	// TopicUserAccountEvents is the user-account-service transactional
	// outbox topic (outbox.topic = user-account.events). One topic,
	// multiple actions — see ActionUserDisplayNameUpdated /
	// ActionUserBioUpdated. Replaces the legacy dedicated topic
	// user-account-settings-updated.
	//
	// Socket: display_name/bio updated {userId, deviceId} →
	// user:update:profile {userId, deviceId} to the owner's other
	// devices (origin device excluded from fan-out). Profile-picture
	// changes stay on TopicUserProfilePictureEvents. Unknown actions
	// are skipped.
	TopicUserAccountEvents = "user-account.events"

	// TopicUserContactsPopulate carries cache-warmup requests for the
	// per-user contacts cache. Emitted by the gateway's IDENTIFY
	// cache-warmup bootstrap when the contacts cache is missing for
	// the connecting user; the consumer (owner service) rebuilds the
	// Redis cache from the source of truth. One action variant —
	// see ActionPopulateContactsCache.
	TopicUserContactsPopulate = "user-contacts-populate"

	// TopicUserAccountPopulate carries cache-warmup requests for the
	// per-user account caches (privacy + notification settings).
	// Emitted by the gateway's IDENTIFY cache-warmup bootstrap when
	// one of those caches is missing; the consumer (user-account
	// service) rebuilds it from the source of truth. Two action
	// variants — see ActionPopulateAccountPrivacyCache /
	// ActionPopulateAccountNotificationCache.
	TopicUserAccountPopulate = "user-account-populate"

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

	// TopicSignalKeysEvents is the signal-keys-service transactional
	// outbox topic (outbox.topic = signal-keys.events). One topic,
	// multiple actions — see ActionUserDeviceAdded /
	// ActionUserDeviceRemoved / ActionUserDeleted /
	// ActionKeyBundleOPKLow. Replaces the legacy dedicated topics
	// user.devices.changed, key_bundle.opk.low,
	// user.sessions.logout_requested, and user-auth.events for
	// device / OPK / logout fan-out into this gateway.
	//
	// Socket contracts are unchanged:
	//   user.device.added   → user:update:devices (ephemeral)
	//   user.device.removed → SESSION_LOGOUT + user:update:devices
	//   user.deleted        → SESSION_LOGOUT per deviceId + user:update:devices
	//   key_bundle.opk.low  → DEVICE_OPK_LOW (ephemeral, target device)
	TopicSignalKeysEvents = "signal-keys.events"

	// TopicUserProfilePictureEvents is the file-manager-service
	// transactional outbox topic for user avatar changes. Two action
	// variants — profile_picture.uploaded and profile_picture.deleted
	// (see the Action* constants below) — both sharing the same inbound
	// shape (ProfilePictureEventData: {userId, fileId}; the producer's
	// extra storage fields are deliberately not mapped). fileId is
	// empty on legacy events still within topic retention. The consumer
	// fans out user:update:profile:picture to the owner's devices and,
	// gated by profile-photo visibility, to the owner's contacts.
	TopicUserProfilePictureEvents = "user.profile-picture.events"

	// TopicGroupProfilePictureEvents is the file-manager-service
	// transactional outbox topic for group avatar changes. Two action
	// variants — group_avatar.updated and group_avatar.deleted (see the
	// Action* constants below) — both sharing the same inbound shape
	// (GroupAvatarEventData: {groupId, fileId}; the producer's extra
	// storage fields are deliberately not mapped). The consumer loads
	// the active roster (GetGroupMemberIDs) and fans out
	// group:state:changed with the group.avatar_updated /
	// group.avatar_deleted client actions.
	TopicGroupProfilePictureEvents = "group.profile-picture.events"

	// TopicGroupEvents carries group-state changes produced when a
	// group's membership, settings, or ownership changes. One topic,
	// multiple action variants (see TypeGroup* in group_events.go).
	// group.created fans out group:state:changed to memberIds.
	// group.member_added fans out group.you_were_added
	// {groupId, addedBy, role, settings, version, systemMessageId} to each
	// users[].userId and group.member_added
	// {groupId, addedBy, users, version, systemMessageId} to remaining members.
	// group.member_removed fans out group.you_were_removed
	// to the removed userId and group.member_removed {groupId, userId, version}
	// to remaining members. group.member_left fans out group.you_left
	// to the leaving userId and group.member_left {groupId, userId, version}
	// to remaining members. group.ownership_transferred,
	// group.member_role_changed, group.name_updated,
	// group.description_updated, and group.settings_updated fan out
	// to every active member (GetGroupMemberIDs). group.deleted fans
	// out group.deleted to memberIds. Also carries
	// ActionGroupMessageReceiptStatus (canonical envelope) for live
	// sender receipt ticks — see group_receipt_status.go.
	TopicGroupEvents = "group.events"

	// TopicGroupMessaging is retained as a legacy topic name constant.
	// Receipt ticks now publish on TopicGroupEvents as
	// ActionGroupMessageReceiptStatus (see group_receipt_status.go);
	// the gateway no longer registers a dedicated consumer here.
	TopicGroupMessaging = "group-messaging"

	// TopicMessageDeliveryMiss is the directed-routing miss hand-off
	// to the durable/offline path. The gateway publishes one JSON
	// DeliveryMiss record per unroutable/undeliverable real-time
	// attempt (store-and-forward + push live elsewhere).
	TopicMessageDeliveryMiss = "message.delivery.miss"

	// TopicMessageState carries per-chat cursor updates (seen /
	// delivered acks and newly arrived messages) from the gateway to
	// the message-state-service via Kafka. Action variants: see the
	// ActionChat* constants. The Kafka key must equal the envelope's
	// data.userId (the owner of the row the event lands on); the
	// service dead-letters any record keyed otherwise.
	TopicMessageState = "message-state"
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

	// ActionUserDisplayNameUpdated / ActionUserBioUpdated are the
	// profile-update actions on TopicUserAccountEvents. Both carry
	// UserAccountSettingsData {userId, deviceId} and fan out the same
	// user:update:profile socket event. (Profile-picture changes are
	// handled on TopicUserProfilePictureEvents, not here.)
	ActionUserDisplayNameUpdated = "user.display_name.updated"
	ActionUserBioUpdated         = "user.bio.updated"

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

	// ActionPopulateAccountPrivacyCache /
	// ActionPopulateAccountNotificationCache are the cache-warmup-request
	// actions on TopicUserAccountPopulate. The owner service rebuilds
	// the per-user account:privacy / account:notification Redis cache
	// when the gateway reports it missing at IDENTIFY.
	ActionPopulateAccountPrivacyCache      = "populate-account-privacy-cache"
	ActionPopulateAccountNotificationCache = "populate-account-notification-cache"

	// ActionProfilePictureUploaded / ActionProfilePictureDeleted
	// discriminate the two variants of TopicUserProfilePictureEvents.
	// Both share the same inbound shape (ProfilePictureEventData); the
	// handler switches on the action to fan out "updated" vs "deleted".
	// Values are case-sensitive and match the producer's contract
	// bit-for-bit.
	ActionProfilePictureUploaded = "profile_picture.uploaded"
	ActionProfilePictureDeleted  = "profile_picture.deleted"

	// ActionGroupAvatarUpdated / ActionGroupAvatarDeleted discriminate
	// the two variants of TopicGroupProfilePictureEvents. Both share
	// the same inbound shape (GroupAvatarEventData); the handler
	// switches on the action to fan out the matching
	// group:state:changed client action. Values are case-sensitive and
	// match the producer's contract bit-for-bit.
	ActionGroupAvatarUpdated = "group_avatar.updated"
	ActionGroupAvatarDeleted = "group_avatar.deleted"

	// ActionChat* are the actions message-state-service accepts on
	// TopicMessageState. The Kafka key is always data.userId, the
	// owner of the row the event lands on.
	ActionChatPeerSeen      = "chat-peer-seen"
	ActionChatPeerDelivered = "chat-peer-delivered"
	ActionChatSelfSeen      = "chat-self-seen"
	ActionChatSelfDelivered = "chat-self-delivered"
	ActionChatMessageNew    = "chat-message-new"
)
