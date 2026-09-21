package group

import "context"

// Client-facing action strings inside StateChangedPayload. These
// are what the socket client switches on; they are not required to
// match the Kafka discriminator (e.g. group.member_added becomes
// YouWereAdded for the added users and MemberAdded for the
// remaining roster, group.member_removed becomes YouWereRemoved
// for the removed user and MemberRemoved for the remaining roster,
// group.member_left becomes YouLeft for the leaving user and
// MemberLeft for the remaining roster, group.member_role_changed
// becomes YourRoleChanged for the affected user and
// MemberRoleChanged for the remaining roster,
// group.ownership_transferred becomes YouBecameOwner
// for the new owner and OwnershipTransferred for the
// remaining roster).
const (
	YouWereAdded         = "group.you_were_added"
	YouWereRemoved       = "group.you_were_removed"
	YouLeft              = "group.you_left"
	YourRoleChanged      = "group.your_role_changed"
	YouBecameOwner       = "group.you_became_owner"
	MemberAdded          = "group.member_added"
	MemberRemoved        = "group.member_removed"
	MemberLeft           = "group.member_left"
	MemberRoleChanged    = "group.member_role_changed"
	OwnershipTransferred = "group.ownership_transferred"
)

// YouWereAddedData is the `data` of group:state:changed when Action
// is YouWereAdded. GroupID and Version are carried; the recipient
// already knows their own userId.
type YouWereAddedData struct {
	GroupID string `json:"groupId"`
	Version int    `json:"version"`
}

// MemberAddedData is the `data` of group:state:changed when Action
// is MemberAdded. Sent to remaining members so they can add the
// new userIds to the local roster and reconcile group version.
type MemberAddedData struct {
	GroupID string   `json:"groupId"`
	UserIDs []string `json:"userIds"`
	Version int      `json:"version"`
}

// YouWereRemovedData is the `data` of group:state:changed when Action
// is YouWereRemoved. Only GroupID is carried; the recipient already
// knows their own userId.
type YouWereRemovedData struct {
	GroupID string `json:"groupId"`
}

// YouLeftData is the `data` of group:state:changed when Action is
// YouLeft. Only GroupID is carried; the recipient already knows
// their own userId. Distinct from YouWereRemoved: the member left
// voluntarily.
type YouLeftData struct {
	GroupID string `json:"groupId"`
}

// MemberRemovedData is the `data` of group:state:changed when Action
// is MemberRemoved. Sent to remaining members so they can drop the
// removed user from the local roster and reconcile group version.
type MemberRemovedData struct {
	GroupID string `json:"groupId"`
	UserID  string `json:"userId"`
	Version int    `json:"version"`
}

// MemberLeftData is the `data` of group:state:changed when Action is
// MemberLeft. Sent to remaining members so they can drop the leaving
// user from the local roster and reconcile group version.
type MemberLeftData struct {
	GroupID string `json:"groupId"`
	UserID  string `json:"userId"`
	Version int    `json:"version"`
}

// YourRoleChangedData is the `data` of group:state:changed when
// Action is YourRoleChanged. The recipient already knows their
// userId; the payload carries the group, the role transition, and
// the group version.
type YourRoleChangedData struct {
	GroupID  string `json:"groupId"`
	FromRole int    `json:"fromRole"`
	ToRole   int    `json:"toRole"`
	Version  int    `json:"version"`
}

// MemberRoleChangedData is the `data` of group:state:changed when
// Action is MemberRoleChanged. Sent to remaining members so they
// can update that user's role on the local roster.
type MemberRoleChangedData struct {
	GroupID  string `json:"groupId"`
	UserID   string `json:"userId"`
	FromRole int    `json:"fromRole"`
	ToRole   int    `json:"toRole"`
	Version  int    `json:"version"`
}

// YouBecameOwnerData is the `data` of group:state:changed when
// Action is YouBecameOwner. The recipient already knows their
// userId; the payload carries the group and version so the client
// can refresh as the new owner.
type YouBecameOwnerData struct {
	GroupID string `json:"groupId"`
	Version int    `json:"version"`
}

// OwnershipTransferredData is the `data` of group:state:changed
// when Action is OwnershipTransferred. Sent to remaining members
// so they can set newOwnerId as owner on the local roster.
type OwnershipTransferredData struct {
	GroupID         string `json:"groupId"`
	NewOwnerID      string `json:"newOwnerId"`
	PreviousOwnerID string `json:"previousOwnerId"`
	Version         int    `json:"version"`
}

// DeletedData is the `data` of group:state:changed when Action is
// TypeGroupDeleted. MemberIDs from Kafka are not forwarded; each
// recipient already knows they were in the group.
type DeletedData struct {
	DeletedBy string `json:"deletedBy"`
	GroupID   string `json:"groupId"`
	Version   int    `json:"version"`
}

// StateChangedPayload is the `data` of the shared socket event
// group:state:changed. Action is the client-facing discriminator;
// Data is that action's typed payload. One socket event name, many
// actions — a new variant does not require a new socket event.
type StateChangedPayload struct {
	Action string `json:"action"`
	Data   any    `json:"data"`
}

// StateChangedFanOut pushes group:state:changed to every listed
// member's live sessions (RouteToUser per member). Best-effort and
// synchronous on the Kafka consume path: empty member lists, empty
// action, or route failures are logged and swallowed. Never panics.
// Never fails the consumer.
//
// Used by: groupevent Kafka handler. The handler decodes and
// validates the envelope; this port does not know Kafka.
type StateChangedFanOut interface {
	FanOut(ctx context.Context, memberIDs []string, payload StateChangedPayload)
}
