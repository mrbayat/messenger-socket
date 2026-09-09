package group

// MemberRole is the group's member-role enum. Values match
// group.v1.GroupMemberRole bit-for-bit.
type MemberRole int32

const (
	MemberRoleUnspecified MemberRole = 0
	MemberRoleOwner       MemberRole = 1
	MemberRoleAdmin       MemberRole = 2
	MemberRoleMember      MemberRole = 3
)

// JoinPolicy is the group's join-policy enum. Values match
// group.v1.GroupJoinPolicy bit-for-bit.
type JoinPolicy int32

const (
	JoinPolicyUnspecified JoinPolicy = 0
	JoinPolicyInviteOnly  JoinPolicy = 1
	JoinPolicyAnyone      JoinPolicy = 2
)

// Settings is the domain shape of GroupSettings from
// GroupInternalService.GetGroupConfig. JSON tags match the
// group-service Redis document (same camelCase as the proto fields).
type Settings struct {
	EditGroupSettings bool       `json:"editGroupSettings"`
	SendNewMessages   bool       `json:"sendNewMessages"`
	AddOtherMembers   bool       `json:"addOtherMembers"`
	InviteViaLink     bool       `json:"inviteViaLink"`
	GroupID           string     `json:"groupId"`
	JoinPolicy        JoinPolicy `json:"joinPolicy"`
	UpdatedAt         string     `json:"updatedAt"`
}

// Group is the domain shape of the full group view returned by
// GetGroupConfig (including nested Settings). Description is nil when
// the upstream optional field is unset. JSON tags match the Redis
// group:info:{id} document.
type Group struct {
	ID           string   `json:"id"`
	Name         string   `json:"name"`
	Description  *string  `json:"description,omitempty"`
	OwnerID      string   `json:"ownerId"`
	CreatedBy    string   `json:"createdBy"`
	MembersCount int32    `json:"membersCount"`
	AdminsCount  int32    `json:"adminsCount"`
	MaxMembers   int32    `json:"maxMembers"`
	Version      int32    `json:"version"`
	CreatedAt    string   `json:"createdAt"`
	UpdatedAt    string   `json:"updatedAt"`
	Settings     Settings `json:"groupSettings"`
}

// Member is one active roster entry from GetGroupMembers.
type Member struct {
	UserID   string
	Role     MemberRole
	JoinedAt string
}

// MemberList is the GetGroupMembers result. TotalCount matches
// len(Members) on the upstream contract.
type MemberList struct {
	Members    []Member
	TotalCount uint32
}
