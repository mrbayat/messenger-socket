// Package keys hosts every cache-key string the gateway produces.
//
// Why package-level functions, not a Keys struct or constants?
//   - Constants can't accept a userID at build time, so they don't fit.
//   - A struct with no state is ceremony — there's nothing to inject.
//   - Functions have zero allocation overhead beyond the resulting
//     string and document themselves at the call site:
//     `keys.AccountPrivacy(userID)` reads exactly as it behaves.
//
// Application services and use cases must reference these helpers
// rather than building keys inline so the prefix, format, or future
// tenant scope changes in exactly one place.
package keys

const (
	accountPrefix = "account:"
)

// AccountPrivacy is the cache key for the privacy-settings record of a
// single user.
func AccountPrivacy(userID string) string {
	return accountPrefix + "privacy:" + userID
}

// AccountNotification is the cache key for the notification-settings
// record of a single user.
func AccountNotification(userID string) string {
	return accountPrefix + "notification:" + userID
}
