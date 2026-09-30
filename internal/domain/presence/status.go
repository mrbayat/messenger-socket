package presence

// PresenceStatus is the wire-level enum for "is this user online or
// offline?". UPPERCASE values match the cross-platform contract — the
// same strings appear in TypeScript clients and other backend
// services.
type PresenceStatus string

const (
	PresenceStatusOnline  PresenceStatus = "ONLINE"
	PresenceStatusOffline PresenceStatus = "OFFLINE"
)

// PtrPresenceStatus returns a pointer to s — useful for filling
// nullable Status fields where you can't take &Constant directly. The
// helper exists at package level so every caller spells the cast the
// same way.
func PtrPresenceStatus(s PresenceStatus) *PresenceStatus { return &s }
