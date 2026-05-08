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

// IsVisible reports whether v expresses an "observable" state — i.e.
// `everyone` or `contacts`. The default `nobody` and any unknown value
// (including the zero value) read as not-visible. Application services
// that map visibility settings to a boolean (e.g. last-seen visibility
// for the heartbeat path) should call this rather than open-coding the
// comparison so the rule changes in exactly one place.
func (v Visibility) IsVisible() bool {
	return v == VisibilityEveryone || v == VisibilityContacts
}
