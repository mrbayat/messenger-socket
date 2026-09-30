package routing

// Epoch is the per-session fencing token. Its invariant is *strictly
// increasing per SocketID*: every (re-)registration attempt for a given
// session carries an Epoch >= any previously stored one, and a re-assert
// bumps it strictly higher. The value is allocated by the owning node (the
// sole owner of a SocketID), so a node-local monotonic counter is
// authoritative — this type only carries and compares, never allocates.
type Epoch uint64

// IsZero reports the unset epoch (no registration).
func (e Epoch) IsZero() bool { return e == 0 }
