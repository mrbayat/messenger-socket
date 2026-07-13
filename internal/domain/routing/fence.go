package routing

// This file states the fencing rules as pure functions. They are the
// SPECIFICATION of the atomic Lua scripts in the Dragonfly adapter
// (register/deregister/reap) and are used directly by unit tests and by any
// in-memory fake registry. The Lua is the authoritative enforcement; these
// functions guarantee the Go side and the Lua side agree on the predicate.

// ShouldRegister is the compare-before-write rule: a registration wins only
// if its epoch is >= the stored epoch for the same SocketID. hasStored=false
// (no prior record) always wins.
func ShouldRegister(incoming Epoch, stored Epoch, hasStored bool) bool {
	if !hasStored {
		return true
	}
	return incoming.GreaterOrEqual(stored)
}

// ShouldDeregister is the compare-and-delete rule: remove only if the stored
// record is this exact registration — same SocketID (implied by the key) AND
// same epoch. A delayed deregister with an older epoch is refused so a newer
// re-registration is never clobbered.
func ShouldDeregister(mine Epoch, stored Epoch, mySocket SocketID, storedSocket SocketID) bool {
	return mySocket == storedSocket && mine.Equal(stored)
}

// ShouldReap is the dead-node reap rule: remove only if the session is still
// owned by the dead node AND has not been re-asserted with a higher epoch
// than the reaper observed at snapshot time.
func ShouldReap(storedNode NodeID, deadNode NodeID, storedEpoch Epoch, memberEpoch Epoch) bool {
	return storedNode == deadNode && storedEpoch.LessOrEqual(memberEpoch)
}
