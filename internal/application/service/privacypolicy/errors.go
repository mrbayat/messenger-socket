package privacypolicy

import "errors"

// ErrEmptyUserID is returned by every PrivacyPolicyService method
// called with an empty viewer or target id. Validation runs before
// any I/O so a bad caller fails fast and we don't pay the goroutine
// spawn for the parallel privacy fetch.
var ErrEmptyUserID = errors.New("privacypolicy: empty user id")
