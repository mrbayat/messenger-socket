package group

import "context"

// Client-facing action strings inside StateChangedPayload. These
// are what the socket client switches on; they are not required to
// match the Kafka discriminator (e.g. group.member_added becomes
// YouWereAdded for the added users and MemberAdded for the
// remaining roster, group.member_removed becomes YouWereRemoved
// for the removed user and MemberRemoved for the remaining roster,
// group.member_left becomes YouLeft for the leaving user and
// MemberLeft for the remaining roster).
const (
	YouWereAdded         = "group.you_were_added"
	YouWereRemoved       = "group.you_were_removed"
	YouLeft              = "group.you_left"
	MemberAdded          = "group.member_added"
	MemberRemoved        = "group.member_removed"
	MemberLeft           = "group.member_left"
	OwnershipTransferred = "group.ownership_transferred"
	MemberRoleChanged    = "group.member_role_changed"
	NameUpdated          = "group.name_updated"
	DescriptionUpdated   = "group.description_updated"
	SettingsUpdated      = "group.settings_updated"
	AvatarUpdated        = "group.avatar_updated"
	AvatarDeleted        = "group.avatar_deleted"
)

// SettingsData is the nested settings block on group:state:changed
// payloads that carry group settings (you_were_added, settings_updated).
// JoinPolicy: 1 invite-only, 2 anyone.
type SettingsData struct {
	AddOtherMembers   bool `json:"addOtherMembers"`
	EditGroupSettings bool `json:"editGroupSettings"`
	InviteViaLink     bool `json:"inviteViaLink"`
	JoinPolicy        int  `json:"joinPolicy"`
	SendNewMessages   bool `json:"sendNewMessages"`
}

// MemberAddedUser is one actor/entry on member-added socket payloads
// (addedBy and users[] share the same shape).
type MemberAddedUser struct {
	DisplayName string `json:"displayName"`
	UserID      string `json:"userId"`
}

// YouWereAddedData is the `data` of group:state:changed when Action
// is YouWereAdded. Sent to the added users so they can join with
// role/settings; each recipient already knows their own userId.
// Version is a TIMEUUID.
type YouWereAddedData struct {
	AddedBy         MemberAddedUser `json:"addedBy"`
	GroupID         string          `json:"groupId"`
	Role            int             `json:"role"`
	Settings        SettingsData    `json:"settings"`
	SystemMessageID string          `json:"systemMessageId"`
	Version         string          `json:"version"`
}

// MemberAddedData is the `data` of group:state:changed when Action
// is MemberAdded. Sent to remaining members so they can add the new
// users locally; role/settings stay on YouWereAdded for the
// recipients. Version is a TIMEUUID.
type MemberAddedData struct {
	AddedBy         MemberAddedUser   `json:"addedBy"`
	GroupID         string            `json:"groupId"`
	SystemMessageID string            `json:"systemMessageId"`
	Users           []MemberAddedUser `json:"users"`
	Version         string            `json:"version"`
}

// YouWereRemovedData is the `data` of group:state:changed when Action
// is YouWereRemoved. Sent to the removed user. Version is a TIMEUUID.
type YouWereRemovedData struct {
	GroupID         string `json:"groupId"`
	RemovedBy       string `json:"removedBy"`
	SystemMessageID string `json:"systemMessageId"`
	UserID          string `json:"userId"`
	Version         string `json:"version"`
}

// YouLeftData is the `data` of group:state:changed when Action is
// YouLeft. GroupID and SystemMessageID are carried; the recipient
// already knows their own userId. Distinct from YouWereRemoved: the
// member left voluntarily.
type YouLeftData struct {
	GroupID         string `json:"groupId"`
	SystemMessageID string `json:"systemMessageId"`
}

// MemberRemovedData is the `data` of group:state:changed when Action
// is MemberRemoved. Sent to remaining members so they can drop the
// removed user from the local roster. Version is a TIMEUUID.
type MemberRemovedData struct {
	GroupID         string `json:"groupId"`
	RemovedBy       string `json:"removedBy"`
	SystemMessageID string `json:"systemMessageId"`
	UserID          string `json:"userId"`
	Version         string `json:"version"`
}

// MemberLeftData is the `data` of group:state:changed when Action is
// MemberLeft. Sent to remaining members so they can drop the leaving
// user from the local roster and reconcile group version.
// Version is a TIMEUUID.
type MemberLeftData struct {
	GroupID         string `json:"groupId"`
	SystemMessageID string `json:"systemMessageId"`
	UserID          string `json:"userId"`
	Version         string `json:"version"`
}

// OwnershipTransferredData is the `data` of group:state:changed when
// Action is OwnershipTransferred. Sent to every active member so
// clients can update local owner/role state.
type OwnershipTransferredData struct {
	GroupID              string `json:"groupId"`
	NewOwnerID           string `json:"newOwnerId"`
	NewOwnerPreviousRole int    `json:"newOwnerPreviousRole"`
	PreviousOwnerID      string `json:"previousOwnerId"`
	SystemMessageID      string `json:"systemMessageId"`
}

// MemberRoleChangedData is the `data` of group:state:changed when
// Action is MemberRoleChanged. Sent to every active member so clients
// can update the target user's role locally.
type MemberRoleChangedData struct {
	FromRole        int    `json:"fromRole"`
	GroupID         string `json:"groupId"`
	SystemMessageID string `json:"systemMessageId"`
	ToRole          int    `json:"toRole"`
	UserID          string `json:"userId"`
}

// NameUpdatedData is the `data` of group:state:changed when Action
// is NameUpdated. Sent to every active member so clients can refresh
// the local group title / system-message timeline.
type NameUpdatedData struct {
	GroupID         string `json:"groupId"`
	SystemMessageID string `json:"systemMessageId"`
	UpdatedBy       string `json:"updatedBy"`
}

// DescriptionUpdatedData is the `data` of group:state:changed when
// Action is DescriptionUpdated. Sent to every active member so
// clients can refresh the local group description / system-message
// timeline.
type DescriptionUpdatedData struct {
	GroupID         string `json:"groupId"`
	SystemMessageID string `json:"systemMessageId"`
	UpdatedBy       string `json:"updatedBy"`
}

// SettingsUpdatedData is the `data` of group:state:changed when
// Action is SettingsUpdated. Sent to every active member so clients
// can replace local group settings.
type SettingsUpdatedData struct {
	GroupID         string       `json:"groupId"`
	Settings        SettingsData `json:"settings"`
	SystemMessageID string       `json:"systemMessageId"`
}

// AvatarUpdatedData is the `data` of group:state:changed when Action
// is AvatarUpdated. Sent to every active member so clients can
// re-fetch the group picture by groupId; UpdatedBy is who changed it.
// The Kafka event's fileId is log-correlation only and deliberately
// not forwarded.
//
// SystemMessageID (TIMEUUID) names the change, the same for every
// redelivered copy, so clients can dedupe against sync/system rows.
type AvatarUpdatedData struct {
	GroupID         string `json:"groupId"`
	UpdatedBy       string `json:"updatedBy"`
	SystemMessageID string `json:"systemMessageId"`
}

// AvatarDeletedData is the `data` of group:state:changed when Action
// is AvatarDeleted. Sent to every active member so clients can drop
// the cached picture and fall back to the default avatar; DeletedBy is
// who removed it.
//
// SystemMessageID (TIMEUUID) names the removal, as on AvatarUpdatedData.
type AvatarDeletedData struct {
	GroupID         string `json:"groupId"`
	DeletedBy       string `json:"deletedBy"`
	SystemMessageID string `json:"systemMessageId"`
}

// DeletedData is the `data` of group:state:changed when Action is
// TypeGroupDeleted. MemberIDs from Kafka are not forwarded; each
// recipient already knows they were in the group. Version is a TIMEUUID.
type DeletedData struct {
	DeletedBy       string `json:"deletedBy"`
	GroupID         string `json:"groupId"`
	SystemMessageID string `json:"systemMessageId"`
	Version         string `json:"version"`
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
