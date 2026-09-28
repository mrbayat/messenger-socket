package socketsession

import (
	"sync"
	"time"
)

// SocketSessionStore holds per-socket session data for the lifetime
// of each connection. The connect-time write and the many subsequent
// reads from concurrent event handlers are all thread-safe.
//
// This is a PERMANENT primitive — the temporary IDENTIFY feature
// populates it, but real authentication will populate and consume
// it the same way. It is intentionally generic ("Set / Get / Delete"
// on UserSessionData); nothing IDENTIFY-specific lives here.
//
// Lifecycle: Set at connect-time, Get from any event handler that
// needs identity, Delete from the disconnect hook. The disconnect
// wiring is permanent infrastructure inside the connection handler;
// without it this in-memory store would leak one entry per
// connection ever made.
type SocketSessionStore interface {
	// Set stores the session for a socket. Called once, at connect
	// time, by the auth flow (today: IdentifyHandler.OnConnect;
	// future: the permanent auth handler).
	Set(socketID string, session UserSessionData)

	// Get returns the session for a socket and whether it was found.
	// Called by any event handler that needs the connected user's
	// identity. The returned UserSessionData is a VALUE copy — the
	// caller can read freely without holding any lock.
	Get(socketID string) (UserSessionData, bool)

	// Delete removes a socket's session. Called from the disconnect
	// hook to prevent unbounded growth of the store. Idempotent:
	// deleting a missing entry is a no-op.
	Delete(socketID string)

	// UpdateTokenExpireTime atomically sets TokenExpireTime on an
	// EXISTING session. Returns true if the session was present and
	// updated, false if no session is stored for socketID (e.g. it
	// disconnected between a read and this call) — in which case
	// nothing is created. Used by the access-token resume flow to sync
	// the session's expiry to a freshly refreshed token's exp WITHOUT
	// the read-modify-write race of Get + Set (which could resurrect a
	// just-deleted entry).
	UpdateTokenExpireTime(socketID string, expiry time.Time) bool

	// SetActive atomically sets Active on an EXISTING session.
	// Returns (changed, found). found is false when no session is
	// stored (nothing is created). changed is true only when the
	// stored value differed from active — callers use that to skip
	// redundant device-online / device-offline NATS publishes.
	SetActive(socketID string, active bool) (changed bool, found bool)
}

// inMemorySocketSessionStore is the default SocketSessionStore.
// Design choice: an in-memory map guarded by sync.RWMutex. Suitable
// for sticky-session deployments (a socket's events all hit the
// same gateway instance) — which matches this project's current
// deployment shape.
//
// Why RWMutex (not Mutex): reads dominate writes. Each connection
// writes once (Set at connect, Delete at disconnect) but is read by
// every event handler for the lifetime of the connection — often
// dozens of reads. RWMutex lets concurrent reads proceed without
// blocking each other.
//
// Map keyed by socket ID (string). Values are copied on Set and
// returned by value from Get — no callers retain pointers into the
// internal map, so mutation of the returned UserSessionData by a
// caller has no effect on the stored copy.
//
// If a future deployment switches to non-sticky load balancing
// (events for one socket landing on different instances), back this
// with Redis: the interface stays identical; only the implementation
// changes. See the follow-up notes in the prompt for the migration
// sketch.
type inMemorySocketSessionStore struct {
	mu       sync.RWMutex
	sessions map[string]UserSessionData
}

// NewSocketSessionStore constructs the default store. Empty map
// preallocated.
func NewSocketSessionStore() SocketSessionStore {
	return &inMemorySocketSessionStore{
		sessions: make(map[string]UserSessionData),
	}
}

// Set writes the session for a socket. Acquires the write lock once;
// the value-type copy into the map is cheap.
func (s *inMemorySocketSessionStore) Set(socketID string, session UserSessionData) {
	if socketID == "" {
		// Defensive: an empty socket id from a broken caller would
		// collide with any other empty-id caller and pollute the
		// map. Silently drop.
		return
	}
	s.mu.Lock()
	s.sessions[socketID] = session
	s.mu.Unlock()
}

// Get returns the session for a socket and whether it was found.
// Read lock — concurrent Gets proceed without blocking each other.
func (s *inMemorySocketSessionStore) Get(socketID string) (UserSessionData, bool) {
	s.mu.RLock()
	session, ok := s.sessions[socketID]
	s.mu.RUnlock()
	return session, ok
}

// Delete removes a socket's session. Idempotent — deleting a missing
// key is a no-op. Called from the disconnect hook (permanent
// infrastructure inside the connection handler).
func (s *inMemorySocketSessionStore) Delete(socketID string) {
	s.mu.Lock()
	delete(s.sessions, socketID)
	s.mu.Unlock()
}

// UpdateTokenExpireTime sets TokenExpireTime on an existing session
// under the write lock. Does NOT create an entry for a missing socket —
// returns false so a resume that races a disconnect cannot resurrect a
// deleted session.
func (s *inMemorySocketSessionStore) UpdateTokenExpireTime(socketID string, expiry time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	session, ok := s.sessions[socketID]
	if !ok {
		return false
	}
	session.TokenExpireTime = expiry
	s.sessions[socketID] = session
	return true
}

// SetActive sets Active on an existing session under the write lock.
// Does NOT create an entry for a missing socket — returns
// (false, false) so an app:state that races a disconnect cannot
// resurrect a deleted session.
func (s *inMemorySocketSessionStore) SetActive(socketID string, active bool) (changed bool, found bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	session, ok := s.sessions[socketID]
	if !ok {
		return false, false
	}
	if session.Active == active {
		return false, true
	}
	session.Active = active
	s.sessions[socketID] = session
	return true, true
}
