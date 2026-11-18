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

	// TopicUserSessionsLogoutRequested carries the LEGACY advisory
	// "log these device sessions out NOW" notifications. Still used
	// by OTP re-login CleanupAllSessions (devices[]). Prefer
	// TopicUserAuthEvents + ActionUserSessionLogoutRequested for
	// single web-device logout once outbox is enabled.
	//
	// Multi-device fanout: ONE inbound event → N outbound
	// SESSION_LOGOUT substrate events (one per device), then
	// user:update:devices to presence subscribers of that userId.
	TopicUserSessionsLogoutRequested = "user.sessions.logout_requested"

	// TopicUserAuthEvents is the user-auth-service transactional
	// outbox topic (outbox.topic). Carries multiple actions; the
	// consumer filters by Action. Web-device logout uses
	// ActionUserSessionLogoutRequested with singular deviceId.
	TopicUserAuthEvents = "user-auth.events"

	// TopicUserDevicesChanged carries advisory "this user's device
	// list changed; clients should refresh" notifications produced
	// by the signal-keys-service whenever a device is registered,
	// renamed, or removed for a user.
	//
	// EPHEMERAL semantics — explicitly NOT a device-event substrate
	// message. The consumer (internal/application/messaging/
	// userdeviceschanged) emits a transient user:update:devices
	// socket nudge to the user's UserPersonal room (every
	// connected session of the user). No persistence, no
	// device_seq, no replay. If a session is offline at delivery
	// the nudge is dropped; the client refreshes its device list
	// on its next reconnect anyway.
	//
	// Payload is the minimal {userId} — forwarded on the socket
	// nudge so subscribers know whose device list changed. The
	// owner refreshes via GET_MY_DEVICES; subscribers via
	// GET_USER_DEVICES (or similar). The nudge is a trigger, not
	// a data transfer.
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

	// TopicGroupEvents carries group-state changes produced when a
	// group's membership, settings, or ownership changes. One topic,
	// multiple action variants (see TypeGroup* in group_events.go).
	// group.created fans out group:state:changed to memberIds.
	// group.member_added fans out group.you_were_added to the added
	// userIds and group.member_added {groupId, userIds, version} to
	// remaining members. group.member_removed fans out group.you_were_removed
	// to the removed userId and group.member_removed {groupId, userId, version}
	// to remaining members. group.member_left fans out group.you_left
	// to the leaving userId and group.member_left {groupId, userId, version}
	// to remaining members. group.member_role_changed fans out
	// group.your_role_changed to the affected userId and
	// group.member_role_changed {groupId, userId, fromRole, toRole, version}
	// to remaining members. group.ownership_transferred fans out
	// group.you_became_owner to the new owner and
	// group.ownership_transferred {groupId, newOwnerId, previousOwnerId, version}
	// to remaining members. group.deleted fans out group.deleted
	// to memberIds. group.updated
	// and group.settings_updated fan out to the live roster.
	TopicGroupEvents = "group.events"

	// TopicGroupMessaging carries group-messaging-service receipt
	// ticks when an Ack crosses the group-wide delivered/read
	// threshold. One topic, one action
	// (ActionGroupMessageReceiptStatus); Delivered vs Read is
	// discriminated by data.status (see group_receipt_status.go).
	// Kafka key is senderUserId. Consumer fans out
	// group:message:delivered:sync / group:message:read:sync to every
	// device of the sender via DeviceEventStore Correlate
	// (usersynccontacts shape).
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

	// ActionUserProfileUpdated is the sole variant of
	// TopicUserAccountSettingsUpdated handled today: a self-targeted
	// profile update carrying UserAccountSettingsData. (Profile-picture
	// changes are handled on the dedicated TopicUserProfilePictureEvents
	// consumer, not here.)
	ActionUserProfileUpdated = "UserProfileUpdated"

	// ActionUserSessionLogoutRequested is the outbox action on
	// TopicUserAuthEvents for single web-device logout
	// (WebLogout / DeviceSessionLogout). Data shape:
	// {userId, deviceId}. Distinct from the legacy
	// TopicUserSessionsLogoutRequested devices[] contract.
	ActionUserSessionLogoutRequested = "user.session.logout_requested"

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
	// Both share the same inbound shape (ProfilePictureEventData);
	// the handler switches on the action to log the correct intent
	// (upload vs delete). Values are case-sensitive and match the
	// producer's contract bit-for-bit.
	ActionProfilePictureUploaded = "profile_picture.uploaded"
	ActionProfilePictureDeleted  = "profile_picture.deleted"

	// ActionChat* are the actions message-state-service accepts on
	// TopicMessageState. The Kafka key is always data.userId, the
	// owner of the row the event lands on.
	ActionChatPeerSeen      = "chat-peer-seen"
	ActionChatPeerDelivered = "chat-peer-delivered"
	ActionChatSelfSeen      = "chat-self-seen"
	ActionChatSelfDelivered = "chat-self-delivered"
	ActionChatMessageNew    = "chat-message-new"
)
