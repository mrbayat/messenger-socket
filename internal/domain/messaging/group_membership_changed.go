package messaging

// GroupMembershipChangedData is the shared Data payload of every
// variant of TopicGroupMembershipChanged. JSON tags use camelCase
// to match the cross-platform producer contract.
//
// All four action variants (membership_removed, membership_leaved,
// membership_added, membership_created) ship with this same shape
// — the routing target set (UserIDs) and the group context
// (GroupID). What differs between variants is the OUTBOUND event
// name and the OUTBOUND payload shape, not the inbound data.
type GroupMembershipChangedData struct {
	UserIDs []string `json:"userIds"`
	GroupID string   `json:"groupId"`
}

// Outbound socket-event payloads. Routing metadata is intentionally
// stripped on both directions: per-user events identify the
// recipient via the target room, so they omit userId; group-room
// events identify the group via the target room, so they omit
// groupId.

// GroupMembershipUserEvent is the outbound payload for every
// per-user emit on this topic: GroupUserSelfRemove,
// GroupUserSelfLeave, GroupUserAddMember, GroupMembershipCreated.
// All four share this shape today — one type, four event names,
// the event name (passed to EmitToRooms) is what discriminates on
// the client. If shapes diverge in the future, splitting is a
// small handler-local change.
type GroupMembershipUserEvent struct {
	GroupID string `json:"groupId"`
}

// GroupUserMembershipChangeEvent is the outbound payload for both
// group-room emits on this topic: GroupUserRemove and
// GroupUserLeave. Same shape, two event names — same consolidation
// rationale as GroupMembershipUserEvent.
type GroupUserMembershipChangeEvent struct {
	UserIDs []string `json:"userIds"`
}
