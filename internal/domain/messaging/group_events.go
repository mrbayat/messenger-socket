package messaging

// Group-state Kafka actions on TopicGroupEvents. Values are
// case-sensitive and match the producer's contract bit-for-bit.
// The Kafka consumer logs every action (known or not) and, for
// implemented variants, delegates socket fan-out to the group
// state-changed service.
const (
	TypeGroupCreated              = "group.created"
	TypeGroupMemberAdded          = "group.member_added"
	TypeGroupMemberRemoved        = "group.member_removed"
	TypeGroupMemberLeft           = "group.member_left"
	TypeGroupOwnershipTransferred = "group.ownership_transferred"
	TypeGroupMemberRoleChanged    = "group.member_role_changed"
	TypeGroupNameUpdated          = "group.name_updated"
	TypeGroupDescriptionUpdated   = "group.description_updated"
	TypeGroupSettingsUpdated      = "group.settings_updated"
	TypeGroupDeleted              = "group.deleted"
)

// GroupSettingsData is the nested settings block on group.created /
// group.member_added / group.settings_updated Kafka (and socket)
// payloads. Field names match the producer bit-for-bit. JoinPolicy:
// 1 invite-only, 2 anyone (see group.JoinPolicy).
type GroupSettingsData struct {
	AddOtherMembers   bool `json:"addOtherMembers"`
	EditGroupSettings bool `json:"editGroupSettings"`
	InviteViaLink     bool `json:"inviteViaLink"`
	JoinPolicy        int  `json:"joinPolicy"`
	SendNewMessages   bool `json:"sendNewMessages"`
}

// GroupCreatedData is the inbound `data` block for TypeGroupCreated.
// Field names match the producer's contract bit-for-bit. Fan-out
// targets are MemberIDs (every current member, including the owner).
// Name/description are not carried — clients resolve them separately.
type GroupCreatedData struct {
	GroupID      string            `json:"groupId"`
	MaxMembers   int               `json:"maxMembers"`
	MemberIDs    []string          `json:"memberIds"`
	MembersCount int               `json:"membersCount"`
	OwnerID      string            `json:"ownerId"`
	Settings     GroupSettingsData `json:"settings"`
}

// GroupMemberAddedUser is one actor/entry on member_added Kafka data
// (addedBy and users[] share the same shape).
type GroupMemberAddedUser struct {
	DisplayName string `json:"displayName"`
	UserID      string `json:"userId"`
}

// GroupMemberAddedData is the inbound `data` block for
// TypeGroupMemberAdded. Field names match the producer's contract
// bit-for-bit. Version is a TIMEUUID string. Fan-out is two sockets:
// group.YouWereAdded {groupId, addedBy{userId,displayName}, role,
// settings, version, systemMessageId} to each Users[].userId, then
// group.MemberAdded {groupId, addedBy, users, version, systemMessageId}
// to the remaining roster (GetGroupMemberIDs, excluding those userIds).
// HasReactivated is Kafka-only (not forwarded).
type GroupMemberAddedData struct {
	AddedBy         GroupMemberAddedUser   `json:"addedBy"`
	GroupID         string                 `json:"groupId"`
	HasReactivated  bool                   `json:"hasReactivated"`
	Role            int                    `json:"role"`
	Settings        GroupSettingsData      `json:"settings"`
	SystemMessageID string                 `json:"systemMessageId"`
	Users           []GroupMemberAddedUser `json:"users"`
	Version         string                 `json:"version"`
}

// GroupMemberRemovedData is the inbound `data` block for
// TypeGroupMemberRemoved. Field names match the producer's contract
// bit-for-bit. Version is a TIMEUUID string. Fan-out is two sockets:
// group.YouWereRemoved {groupId, removedBy, userId, version,
// systemMessageId} to UserID, then group.MemberRemoved
// {groupId, removedBy, userId, version, systemMessageId} to the
// remaining roster (GetGroupMemberIDs, excluding UserID).
// PreviousRole is Kafka-only (not forwarded).
type GroupMemberRemovedData struct {
	GroupID         string `json:"groupId"`
	PreviousRole    int    `json:"previousRole"`
	RemovedBy       string `json:"removedBy"`
	SystemMessageID string `json:"systemMessageId"`
	UserID          string `json:"userId"`
	Version         string `json:"version"`
}

// GroupMemberLeftData is the inbound `data` block for
// TypeGroupMemberLeft. Field names match the producer's contract
// bit-for-bit. Version is a TIMEUUID string. Fan-out is two sockets:
// group.YouLeft to UserID, then group.MemberLeft
// {groupId, userId, version, systemMessageId} to the remaining roster
// (GetGroupMemberIDs, excluding UserID).
type GroupMemberLeftData struct {
	GroupID         string `json:"groupId"`
	PreviousRole    int    `json:"previousRole"`
	SystemMessageID string `json:"systemMessageId"`
	UserID          string `json:"userId"`
	Version         string `json:"version"`
}

// GroupOwnershipTransferredData is the inbound `data` block for
// TypeGroupOwnershipTransferred. Field names match the producer's
// contract bit-for-bit. Fan-out is group.OwnershipTransferred to
// every active member (GetGroupMemberIDs; Kafka has no memberIds).
type GroupOwnershipTransferredData struct {
	GroupID              string `json:"groupId"`
	NewOwnerID           string `json:"newOwnerId"`
	NewOwnerPreviousRole int    `json:"newOwnerPreviousRole"`
	PreviousOwnerID      string `json:"previousOwnerId"`
	SystemMessageID      string `json:"systemMessageId"`
}

// GroupMemberRoleChangedData is the inbound `data` block for
// TypeGroupMemberRoleChanged. Field names match the producer's
// contract bit-for-bit. Fan-out is group.MemberRoleChanged to every
// active member (GetGroupMemberIDs; Kafka has no memberIds).
type GroupMemberRoleChangedData struct {
	FromRole        int    `json:"fromRole"`
	GroupID         string `json:"groupId"`
	SystemMessageID string `json:"systemMessageId"`
	ToRole          int    `json:"toRole"`
	UserID          string `json:"userId"`
}

// GroupNameUpdatedData is the inbound `data` block for
// TypeGroupNameUpdated. Field names match the producer's contract
// bit-for-bit. Fan-out is group.NameUpdated
// {groupId, updatedBy, systemMessageId} to every active member
// (GetGroupMemberIDs; Kafka has no memberIds).
type GroupNameUpdatedData struct {
	GroupID         string `json:"groupId"`
	SystemMessageID string `json:"systemMessageId"`
	UpdatedBy       string `json:"updatedBy"`
}

// GroupDescriptionUpdatedData is the inbound `data` block for
// TypeGroupDescriptionUpdated. Field names match the producer's
// contract bit-for-bit. Fan-out is group.DescriptionUpdated
// {groupId, updatedBy, systemMessageId} to every active member
// (GetGroupMemberIDs; Kafka has no memberIds).
type GroupDescriptionUpdatedData struct {
	GroupID         string `json:"groupId"`
	SystemMessageID string `json:"systemMessageId"`
	UpdatedBy       string `json:"updatedBy"`
}

// GroupSettingsUpdatedData is the inbound `data` block for
// TypeGroupSettingsUpdated. Field names match the producer's contract
// bit-for-bit. Fan-out is group.SettingsUpdated to every active
// member (GetGroupMemberIDs; Kafka has no memberIds).
type GroupSettingsUpdatedData struct {
	GroupID         string            `json:"groupId"`
	Settings        GroupSettingsData `json:"settings"`
	SystemMessageID string            `json:"systemMessageId"`
}

// GroupDeletedData is the inbound `data` block for TypeGroupDeleted.
// Field names match the producer's contract bit-for-bit. Version is a
// TIMEUUID string. MemberIDs are routing-only (roster snapshotted at
// delete time; GetGroupMemberIDs is not used). The socket payload is
// group.DeletedData {groupId, deletedBy, version, systemMessageId}.
type GroupDeletedData struct {
	DeletedBy       string   `json:"deletedBy"`
	GroupID         string   `json:"groupId"`
	MemberIDs       []string `json:"memberIds"`
	SystemMessageID string   `json:"systemMessageId"`
	Version         string   `json:"version"`
}
