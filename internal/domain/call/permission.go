package call

// CallPermission is the outcome of "may this caller call this callee?".
//
// The zero value is CallPermissionDenied so an uninitialised result
// fails closed — a call is never placed by accident.
type CallPermission int

const (
	// CallPermissionDenied — the callee's calls-privacy setting does not
	// admit the caller (nobody, contacts-only and caller not a contact,
	// or an unknown setting value).
	CallPermissionDenied CallPermission = iota

	// CallPermissionBlocked — the callee has blocked the caller. Kept
	// distinct from Denied so the handler can hide the block behind an
	// occupied-line response.
	CallPermissionBlocked

	// CallPermissionAllowed — the call may proceed.
	CallPermissionAllowed
)

// IsAllowed reports whether the call may proceed.
func (p CallPermission) IsAllowed() bool { return p == CallPermissionAllowed }

// String returns a stable, log-friendly name.
func (p CallPermission) String() string {
	switch p {
	case CallPermissionAllowed:
		return "allowed"
	case CallPermissionBlocked:
		return "blocked"
	default:
		return "denied"
	}
}
