// Package account holds the gateway's domain types for the
// user-account service. Pure Go — no protobuf, gRPC, or transport
// imports.
package account

// Visibility is a string-backed enum for the various per-user visibility
// settings (`last_seen`, `profile_photo`, `status`, `calls`, `groups`).
//
// Why a typed enum rather than a plain string?
//   - The constants document what valid values look like at the type
//     site; callers don't have to grep for the magic strings.
//   - Comparisons like `settings.LastSeenVisibility == account.VisibilityContacts`
//     read clearly and survive future refactors.
//   - The underlying type is still string, so the adapter can preserve
//     unknown values verbatim — forward-compatible if the upstream
//     service introduces new visibility levels without breaking us.
//   - Zero runtime cost: `type Visibility string` has the same memory
//     shape as string; the proto-to-domain cast is free.
type Visibility string

// Canonical visibility values. Unknown values from the wire are
// preserved as-is rather than rejected.
const (
	VisibilityEveryone Visibility = "everyone"
	VisibilityContacts Visibility = "contacts"
	VisibilityNobody   Visibility = "nobody"
)

// IsKnown reports whether v is one of the canonical values. The adapter
// does not enforce this — callers may use it for validation, but the
// gateway forwards unknown values to handlers unchanged.
func (v Visibility) IsKnown() bool {
	switch v {
	case VisibilityEveryone, VisibilityContacts, VisibilityNobody:
		return true
	default:
		return false
	}
}

// UserPrivacySettings is the domain shape of a user's privacy settings.
type UserPrivacySettings struct {
	UserID                        string
	LastSeenVisibility            Visibility
	ProfilePhotoVisibility        Visibility
	StatusVisibility              Visibility
	ReadReceiptsEnabled           bool
	CallsVisibility               Visibility
	GroupsVisibility              Visibility
	TwoStepVerificationPINEnabled bool
}

// UserNotificationSettings is the domain shape of a user's notification
// settings.
type UserNotificationSettings struct {
	UserID                   string
	PushNotificationsEnabled bool
	SoundEnabled             bool
	VibrationEnabled         bool
	ShowPreview              bool
	MuteAllChats             bool
	MuteGroupChats           bool
	MutePrivateChats         bool
	DoNotDisturbMode         bool
}
