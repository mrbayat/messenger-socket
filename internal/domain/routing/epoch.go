package routing

// Epoch is the per-session fencing token. Its invariant is *strictly
// increasing per SocketID*: every (re-)registration attempt for a given
// session carries an Epoch >= any previously stored one, and a re-assert
// bumps it strictly higher. The value is allocated by the owning node (the
// sole owner of a SocketID), so a node-local monotonic counter is
// authoritative — this type only carries and compares, never allocates.
type Epoch uint64

// GreaterOrEqual is the register fence: a registration wins only when its
// epoch is >= the stored one.
func (e Epoch) GreaterOrEqual(other Epoch) bool { return e >= other }

// Equal is the deregister fence: a compare-and-delete removes an entry only
// when the caller's epoch equals the stored one (this exact registration).
func (e Epoch) Equal(other Epoch) bool { return e == other }

// LessOrEqual is the reap fence: a dead-node reap removes a session only
// when the live stored epoch is <= the epoch recorded at reaper-snapshot
// time (i.e. it has not been re-asserted with a higher epoch).
func (e Epoch) LessOrEqual(other Epoch) bool { return e <= other }

// IsZero reports the unset epoch (no registration).
func (e Epoch) IsZero() bool { return e == 0 }
