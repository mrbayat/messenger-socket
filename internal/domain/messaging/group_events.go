package messaging

// Group-state Kafka actions on TopicGroupEvents. Values are
// case-sensitive and match the producer's contract bit-for-bit.
// The Kafka consumer logs every action (known or not) and, for
// implemented variants, delegates socket fan-out to the group
// state-changed service. group.updated and group.settings_updated
// fan out to the live roster (GroupInfoService.GetGroupMemberIDs).
const (
	TypeGroupCreated              = "group.created"
	TypeGroupUpdated              = "group.updated"
	TypeGroupSettingsUpdated      = "group.settings_updated"
	TypeGroupMemberAdded          = "group.member_added"
	TypeGroupMemberRemoved        = "group.member_removed"
	TypeGroupMemberLeft           = "group.member_left"
	TypeGroupOwnershipTransferred = "group.ownership_transferred"
	TypeGroupMemberRoleChanged    = "group.member_role_changed"
	TypeGroupDeleted              = "group.deleted"
)

// GroupCreatedData is the inbound `data` block for TypeGroupCreated.
// Field names match the producer's contract bit-for-bit. Fan-out
// targets are MemberIDs (every current member, including the owner).
type GroupCreatedData struct {
	Description  string   `json:"description"`
	GroupID      string   `json:"groupId"`
	MaxMembers   int      `json:"maxMembers"`
	MemberIDs    []string `json:"memberIds"`
	MembersCount int      `json:"membersCount"`
	Name         string   `json:"name"`
	OwnerID      string   `json:"ownerId"`
	Version      int      `json:"version"`
}

// GroupUpdatedData is the inbound `data` block for TypeGroupUpdated.
// Field names match the producer's contract bit-for-bit. Fan-out
// targets are the live roster from GetGroupMemberIDs(GroupID); the
// socket action is TypeGroupUpdated and this struct is forwarded as
// `data`.
type GroupUpdatedData struct {
	Description string `json:"description"`
	GroupID     string `json:"groupId"`
	Name        string `json:"name"`
	Version     int    `json:"version"`
}

// GroupSettingsUpdatedData is the inbound `data` block for
// TypeGroupSettingsUpdated. Field names match the producer's
// contract bit-for-bit. Fan-out targets are the live roster from
// GetGroupMemberIDs(GroupID); the socket action is
// TypeGroupSettingsUpdated and this struct is forwarded as `data`.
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
// bit-for-bit. Fan-out is two sockets: group.YouWereAdded to
// UserIDs, then group.MemberAdded {groupId, userIds, version} to
// the remaining roster (GetGroupMemberIDs, excluding UserIDs).
type GroupMemberAddedData struct {
	GroupID string   `json:"groupId"`
	Role    int      `json:"role"`
	UserIDs []string `json:"userIds"`
	Version int      `json:"version"`
}

// GroupMemberRemovedData is the inbound `data` block for
// TypeGroupMemberRemoved. Field names match the producer's contract
// bit-for-bit. Fan-out is two sockets: group.YouWereRemoved to
// UserID, then group.MemberRemoved {groupId, userId, version} to the
// remaining roster (GetGroupMemberIDs, excluding UserID).
type GroupMemberRemovedData struct {
	GroupID      string `json:"groupId"`
	PreviousRole int    `json:"previousRole"`
	UserID       string `json:"userId"`
	Version      int    `json:"version"`
}

// GroupMemberLeftData is the inbound `data` block for
// TypeGroupMemberLeft. Field names match the producer's contract
// bit-for-bit. Fan-out is two sockets: group.YouLeft to UserID,
// then group.MemberLeft {groupId, userId, version} to the remaining roster
// (GetGroupMemberIDs, excluding UserID).
type GroupMemberLeftData struct {
	GroupID      string `json:"groupId"`
	PreviousRole int    `json:"previousRole"`
	UserID       string `json:"userId"`
	Version      int    `json:"version"`
}

// GroupMemberRoleChangedData is the inbound `data` block for
// TypeGroupMemberRoleChanged. Field names match the producer's
// contract bit-for-bit. Fan-out is two sockets: group.YourRoleChanged
// to UserID, then group.MemberRoleChanged
// {groupId, userId, fromRole, toRole, version} to the remaining
// roster (GetGroupMemberIDs, excluding UserID).
type GroupMemberRoleChangedData struct {
	FromRole int    `json:"fromRole"`
	GroupID  string `json:"groupId"`
	ToRole   int    `json:"toRole"`
	UserID   string `json:"userId"`
	Version  int    `json:"version"`
}

// GroupOwnershipTransferredData is the inbound `data` block for
// TypeGroupOwnershipTransferred. Field names match the producer's
// contract bit-for-bit. Fan-out is two sockets: group.YouBecameOwner
// to NewOwnerID, then group.OwnershipTransferred
// {groupId, newOwnerId, previousOwnerId, version} to the remaining
// roster (GetGroupMemberIDs, excluding NewOwnerID).
type GroupOwnershipTransferredData struct {
	GroupID              string `json:"groupId"`
	NewOwnerID           string `json:"newOwnerId"`
	NewOwnerPreviousRole int    `json:"newOwnerPreviousRole"`
	PreviousOwnerID      string `json:"previousOwnerId"`
	Version              int    `json:"version"`
}

// GroupDeletedData is the inbound `data` block for TypeGroupDeleted.
// Field names match the producer's contract bit-for-bit. MemberIDs
// are routing-only (roster snapshotted at delete time;
// GetGroupMemberIDs is not used). The socket payload is
// group.DeletedData {groupId, deletedBy, version}.
type GroupDeletedData struct {
	DeletedBy string   `json:"deletedBy"`
	GroupID   string   `json:"groupId"`
	MemberIDs []string `json:"memberIds"`
	Version   int      `json:"version"`
}
