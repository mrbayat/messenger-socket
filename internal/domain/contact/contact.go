// Package contact holds the gateway's contact-graph domain types.
// Pure Go — no infrastructure imports.
package contact

// ContactType is the strongly-typed enum identifying which subset of
// a user's contact graph callers want to see.
//
// Phase 13 implements only ContactTypeAll and ContactTypeOutgoing; an
// `incoming`-only mode (or others) extends the enum and adds a switch
// arm in the service — recipe, not refactor.
type ContactType string

const (
	// ContactTypeAll yields the union of outgoing and incoming
	// contacts with blocked users removed.
	ContactTypeAll ContactType = "all"

	// ContactTypeOutgoing yields only the user's outgoing-contact
	// set, with blocked users removed. Blocked filtering applies in
	// both modes — block-list semantics are a privacy invariant, not
	// a per-mode option.
	ContactTypeOutgoing ContactType = "outgoing"
)

// IsValid reports whether c is one of the canonical values. Use it
// as the boundary check before any I/O.
func (c ContactType) IsValid() bool {
	switch c {
	case ContactTypeAll, ContactTypeOutgoing:
		return true
	default:
		return false
	}
}
