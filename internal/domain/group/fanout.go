package group

import "context"

// Client-facing action strings inside StateChangedPayload. These
// are what the socket client switches on; they are not required to
// match the Kafka discriminator (e.g. group.member_added becomes
// YouWereAdded, group.member_removed becomes YouWereRemoved).
const (
	YouWereAdded   = "group.you_were_added"
	YouWereRemoved = "group.you_were_removed"
)

// YouWereAddedData is the `data` of group:state:changed when Action
// is YouWereAdded. Only GroupID is carried; the recipient already
// knows their own userId.
type YouWereAddedData struct {
	GroupID string `json:"groupId"`
}

// YouWereRemovedData is the `data` of group:state:changed when Action
// is YouWereRemoved. Only GroupID is carried; the recipient already
// knows their own userId.
type YouWereRemovedData struct {
	GroupID string `json:"groupId"`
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
