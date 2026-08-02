package presence

// UserPresenceUpdateData is the payload of the user:presence:update
// event (both inbound and outbound — the event name is the same in
// both directions, matching the cross-platform contract).
//
// Reuses ResolvedPresence directly — the hidden-shape semantic is
// owned by that type, so handlers/use cases never have to construct a
// special "no info" payload.
type UserPresenceUpdateData struct {
	UserID   string           `json:"userId"`
	Presence ResolvedPresence `json:"presence"`
}

// UserPresenceContactsData is the outbound payload of the
// user:presence:contacts:ack event. Entries preserve the inbound
// userIds order; each entry reuses UserPresenceUpdateData so the
// per-user wire shape stays identical to the single-user event.
type UserPresenceContactsData struct {
	Presences []UserPresenceUpdateData `json:"presences"`
}
