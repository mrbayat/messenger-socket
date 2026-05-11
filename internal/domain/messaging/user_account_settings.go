package messaging

// UserAccountSettingsData is the Data payload of every variant of
// TopicUserAccountSettingsUpdated. JSON tags use camelCase to match
// the cross-platform producer contract bit-for-bit.
//
// Both action variants (UserProfileUpdated and
// UserProfilePictureUpdated) carry the same shape today — just the
// owner's userId. The same struct doubles as the outbound socket
// payload for both variants; the spec forbids unnecessary mapping
// between near-identical types. If the shapes ever diverge,
// splitting them is a small, handler-local change.
//
// Outbound semantics: UserID is always the OWNER (the user whose
// profile or picture changed) — not the recipient. For the
// picture-update fan-out, the recipient is each contact of the
// owner, but the payload still carries the owner so the recipient's
// UI knows whose avatar to refresh.
type UserAccountSettingsData struct {
	UserID string `json:"userId"`
}
