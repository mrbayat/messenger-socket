package socketsession

import "sync"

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
