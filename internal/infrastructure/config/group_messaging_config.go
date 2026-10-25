package config

// GroupMessagingConfig holds app-level group-messaging knobs (not the
// gRPC dial settings under GRPC.GroupMessaging).
type GroupMessagingConfig struct {
	// MaxUnreadGroups caps distinct groupIds on group:unread:get.
	// Must stay at or below GMS max_unread_groups.
	MaxUnreadGroups int
	// MaxListPage caps limit on group:messages:list.
	// Must stay at or below GMS messaging.max_list_page (≤ 100).
	MaxListPage int
}
