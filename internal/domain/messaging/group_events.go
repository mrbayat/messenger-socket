package messaging

// Group-state Kafka actions on TopicGroupEvents. Values are
// case-sensitive and match the producer's contract bit-for-bit.
// The Kafka consumer logs every action (known or not) and, for
// implemented variants, delegates socket fan-out to the group
// state-changed service. Unimplemented actions stay log-only.
const (
	TypeGroupCreated              = "group.created"
	TypeGroupUpdated              = "group.updated"
	TypeGroupSettingsUpdated      = "group.settings_updated"
	TypeGroupMemberAdded          = "group.member_added"
	TypeGroupMemberRemoved        = "group.member_removed"
	TypeGroupMemberLeft           = "group.member_left"
	TypeGroupOwnershipTransferred = "group.ownership_transferred"
	TypeGroupMemberRoleChanged    = "group.member_role_changed"
)

// GroupCreatedData is the inbound `data` block for TypeGroupCreated.
// Field names match the producer's contract bit-for-bit. Fan-out
// targets are MemberIDs (every current member, including the owner).
type GroupCreatedData struct {
	Description  string   `json:"description"`
	MaxMembers   int      `json:"maxMembers"`
	MemberIDs    []string `json:"memberIds"`
	MembersCount int      `json:"membersCount"`
	Name         string   `json:"name"`
	OwnerID      string   `json:"ownerId"`
}

// GroupUpdatedData is the inbound `data` block for TypeGroupUpdated.
// Field names match the producer's contract bit-for-bit. Socket
// fan-out is deferred; this phase only types the payload so a later
// phase can emit group:state:changed without changing the Kafka
// decode path.
type GroupUpdatedData struct {
	Description string `json:"description"`
	GroupID     string `json:"groupId"`
	Name        string `json:"name"`
	Version     int    `json:"version"`
}

// GroupSettingsUpdatedData is the inbound `data` block for
// TypeGroupSettingsUpdated. Field names match the producer's
// contract bit-for-bit. Socket fan-out is deferred; this phase only
// types the payload so a later phase can emit group:state:changed
// without changing the Kafka decode path.
type GroupSettingsUpdatedData struct {
	AddOtherMembers   bool   `json:"addOtherMembers"`
	EditGroupSettings bool   `json:"editGroupSettings"`
	GroupID           string `json:"groupId"`
	InviteViaLink     bool   `json:"inviteViaLink"`
	JoinPolicy        int    `json:"joinPolicy"`
	SendNewMessages   bool   `json:"sendNewMessages"`
	Version           int    `json:"version"`
}

// GroupMemberAddedData is the inbound `data` block for
// TypeGroupMemberAdded. Field names match the producer's contract
// bit-for-bit. Fan-out targets are UserIDs (the newly added
// members). The socket action is group.YouWereAdded, not the Kafka
// discriminator — the client hears "you were added to this group".
type GroupMemberAddedData struct {
	GroupID string   `json:"groupId"`
	Role    int      `json:"role"`
	UserIDs []string `json:"userIds"`
	Version int      `json:"version"`
}

// GroupMemberRemovedData is the inbound `data` block for
// TypeGroupMemberRemoved. Field names match the producer's contract
// bit-for-bit. Fan-out target is UserID (the removed member). The
// socket action is group.YouWereRemoved, not the Kafka
// discriminator — the client hears "you were removed from this group".
type GroupMemberRemovedData struct {
	GroupID      string `json:"groupId"`
	PreviousRole int    `json:"previousRole"`
	UserID       string `json:"userId"`
	Version      int    `json:"version"`
}
