// Package hello implements the permanent connect-time authentication
// hook. Authentication is performed by the upstream APISIX gateway,
// which verifies the JWT access token and injects the verified claims
// as handshake headers. This hook consumes those headers, validates
// them, builds the in-memory session, stores it for the connection's
// lifetime, and joins the user's rooms.
//
// This service does NOT validate JWTs — it trusts the gateway-injected
// headers and only checks that they are present and well-formed.
//
// On every new socket connection (OnConnect):
//
//  1. Build + validate the session from the handshake headers
//     (X-User-Id must be a valid UUIDv7, X-Device-Id non-empty,
//     X-User-Role one of user.mobile/user.web, X-Platform-Id one of
//     Android/Web, X-Token-Expire-Time a not-past timestamp,
//     X-User-Display-Name and X-Real-Ip present).
//  2. Any failure → disconnect the socket silently. No session is
//     stored and no room is joined; the client receives a
//     transport-level disconnect with no payload explaining WHY
//     (privacy-preserving, matching the pattern used elsewhere).
//  3. On success → store the session in the SocketSessionStore and
//     join the user's personal + device rooms.
//
// No event is emitted to the client after a successful connect.
package hello

import (
	"context"
	"net/http"
	"time"

	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat/room"
	"socket-gateway-service/internal/domain/deviceevent"
)

// OnConnect runs the connect-time authentication for a freshly
// connected socket. It is the single function the connection handler
// calls into this package.
//
// Behaviour:
//
//   - Build + validate the session from the handshake headers. Invalid
//     → socket.Disconnect(true), return. Silent — no event emitted.
//   - Valid → store the session, then join the user's personal room,
//     the user-device room, and the device-event room. If any join
//     fails, roll back the stored session and disconnect the socket so
//     it never lingers in a half-joined state.
//
// Returns nothing so the connection handler doesn't have to branch on
// the outcome — the integration stays a single line.
func OnConnect(ctx context.Context, s *socket.Socket, store socketsession.SocketSessionStore, rooms port.RoomJoiner) {
	socketID := string(s.Id())

	hs := s.Handshake()
	if hs == nil {
		// Defensive: a missing handshake shouldn't happen on a freshly
		// connected socket. Treat as an invalid connection.
		s.Disconnect(true)
		return
	}

	session, ok := socketsession.BuildSessionFromHeaders(http.Header(hs.Headers), time.Now())
	if !ok {
		// One or more injected headers missing/invalid — silent
		// disconnect. No session stored, no room joined.
		s.Disconnect(true)
		return
	}

	// Store the session for the connection's lifetime. After this the
	// per-event auth middleware finds a stored session and re-validates
	// it (including token expiry) on every subsequent event.
	store.Set(socketID, session)

	// Join the user's rooms via the room joiner port (socketID
	// indirection — the established convention; the disconnect handler
	// leaves the same rooms via the same port). A join failure rolls
	// back the stored session and disconnects the socket.
	joins := []string{
		room.UserPersonal(session.UserID),
		room.UserDevice(session.UserID, session.DeviceID),
		deviceevent.DeviceRoom(session.DeviceID),
	}
	for _, roomName := range joins {
		if err := rooms.Join(ctx, socketID, roomName); err != nil {
			store.Delete(socketID)
			s.Disconnect(true)
			return
		}
	}
}
