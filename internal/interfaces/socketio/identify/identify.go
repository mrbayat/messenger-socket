// Package identify implements a TEMPORARY connection-time
// session-resolution event. Like the HELLO package, it is
// intentionally isolated so it can be removed cleanly:
//
//   - Deleting this package directory
//   - Deleting the identifyHandler.OnConnect(...) call from the
//     connection handler
//   - Deleting the identify handler's DI registration + the
//     identifyHandler parameter on socketiohandler.Install
//
// = the IDENTIFY feature is fully gone.
//
// Critically, this package's removal does NOT delete the permanent
// internal/application/socketsession package — the SessionExtractor,
// SocketSessionStore, and SessionReader live there for real auth's
// future use, and the disconnect cleanup of the SocketSessionStore
// inside the connection handler is permanent infrastructure that
// stays.
//
// The flow at connect:
//
//  1. Extract session id from handshake (auth → cookie). Uses the
//     PERMANENT socketsession.SessionExtractor.
//  2. Missing → silent disconnect.
//  3. Read full session from Redis via SessionReader.
//     - not-found → silent disconnect (expected: expired session).
//     - error → emit INTERNAL_SERVER_ERROR + disconnect.
//  4. Store session in the PERMANENT SocketSessionStore so other
//     handlers can read it for the connection's lifetime.
//  5. Join the receiver's personal + device rooms via direct
//     socket.Join (rooms named via the permanent room strategy).
//  6. Emit IDENTIFY_ACK last — after rooms are joined — so
//     "ack received" reliably implies "fully set up."
//
// TODO(cleanup): remove this package and its single call site when
// real authentication replaces it.
package identify

import (
	"context"
	"time"

	"github.com/zishang520/socket.io/v2/socket"

	"github.com/matfa/api-gateway-websocket/internal/application/response"
	"github.com/matfa/api-gateway-websocket/internal/application/socketsession"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/room"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
	domainsocketio "github.com/matfa/api-gateway-websocket/internal/domain/socketio"
)

// EventIdentifyAck is the wire-level event name emitted on a
// successful identify. Local to this package so deleting the
// package deletes the constant. (The inbound EventIdentify constant
// is reserved for the future client-initiated variant if product
// asks for it; today the gateway initiates at connect time.)
const (
	EventIdentify    = "IDENTIFY"
	EventIdentifyAck = "IDENTIFY_ACK"
)

// Static config values returned in IDENTIFY_ACK.config. Per spec.
// These are pure protocol constants — the gateway does NOT act on
// them itself; the client uses them to drive its own heartbeat /
// reconnect behaviour.
const (
	identifyHeartbeatIntervalMs   = 30000
	identifyMaxReconnects         = 3
	identifyReconnectIntervalSecs = 3
)

// IdentifyAckProfile carries the only piece of session data that
// crosses the wire — the user id. The full UserSessionData has
// AuthKeyPair, SessionKeyPair, Roles, IPAddress etc., all of which
// are SERVER-INTERNAL. Only UserID is exposed.
type IdentifyAckProfile struct {
	ID string `json:"id"`
}

// IdentifyAckEnc holds encryption-handshake material. ALL fields are
// empty strings in this phase — placeholders for a future
// encryption-handshake feature that this gateway doesn't yet
// implement.
//
// TODO(e2ee): populate ServerEphPub / IVPrefix4 / Salt with real
// ephemeral key material when the encryption handshake is
// implemented. Empty strings now are intentional and explicit; a
// fake non-empty value would be worse than empty (the client would
// believe it has key material when it doesn't).
type IdentifyAckEnc struct {
	ServerEphPub string `json:"serverEphPub"`
	IVPrefix4    string `json:"ivPrefix4"`
	Salt         string `json:"salt"`
}

// IdentifyAckConfig carries protocol-tuning constants the client
// uses to drive its connection lifecycle.
type IdentifyAckConfig struct {
	Timestamp                     int64 `json:"timestamp"`
	HeartbeatIntervalMilliSeconds int   `json:"heartbeatIntervalMilliSeconds"`
	MaxReconnects                 int   `json:"maxReconnects"`
	ReconnectIntervalSeconds      int   `json:"reconnectIntervalSeconds"`
}

// IdentifyAckData is the data block of the IDENTIFY_ACK envelope.
// The full wire shape (matching every other server→client frame in
// this gateway) is response.Success(EventIdentifyAck, IdentifyAckData):
//
//	{
//	  "event": "IDENTIFY_ACK",
//	  "status": "success",
//	  "data": { profile: { id: ... }, enc: { ... }, config: { ... } }
//	}
type IdentifyAckData struct {
	Profile IdentifyAckProfile `json:"profile"`
	Enc     IdentifyAckEnc     `json:"enc"`
	Config  IdentifyAckConfig  `json:"config"`
}

// Handler implements the IDENTIFY connection-time flow. The five
// dependencies are:
//
//   - extractor — permanent SessionExtractor for the handshake parse.
//   - reader    — permanent SessionReader (Redis-backed) for the
//     auth:session:* lookup.
//   - store     — permanent SocketSessionStore where the session is
//     persisted for the connection's lifetime.
//   - errors    — permanent SocketErrorResponder for the
//     INTERNAL_SERVER_ERROR path.
//   - emit      — permanent port.Emitter for the IDENTIFY_ACK frame.
//     Imported indirectly via the socket type's Emit
//     method (which matches the project's
//     channel="message" + envelope-in-payload contract
//     when wrapped with response.Success below).
//
// Stateless once constructed; safe for concurrent use across
// connections.
type Handler struct {
	extractor socketsession.SessionExtractor
	reader    socketsession.SessionReader
	store     socketsession.SocketSessionStore
	errors    domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its four dependencies. The emit
// path uses the socket's own Emit method directly so no port.Emitter
// is injected — matching the HELLO package's pattern (which also
// emits via the socket directly to keep the temporary feature's
// integration surface minimal).
func NewHandler(
	extractor socketsession.SessionExtractor,
	reader socketsession.SessionReader,
	store socketsession.SocketSessionStore,
	errors domainsocketio.SocketErrorResponder,
) *Handler {
	return &Handler{
		extractor: extractor,
		reader:    reader,
		store:     store,
		errors:    errors,
	}
}

// OnConnect runs the IDENTIFY flow at connect time. This is the
// ONLY function the permanent connection handler should call into
// this package.
//
// Five sequential steps; the strict ordering is the
// correctness story:
//
//  1. Extract session id (auth → cookie).
//  2. Read the full session from Redis.
//  3. Store the session in SocketSessionStore so every later event
//     handler on this socket can read identity.
//  4. Join the user's personal + device rooms. AFTER store-write
//     (so concurrent events on the same socket find identity
//     before they could conceivably receive a room-targeted frame).
//  5. Emit IDENTIFY_ACK LAST — after rooms joined. ACK is the
//     "you're fully set up" signal; firing it before the joins
//     would let a fast client trigger a room-targeted reply
//     before its socket is actually in the room.
//
// Disconnect paths in steps 1-3 are silent (no event) except the
// infra-failure case in step 2 which emits INTERNAL_SERVER_ERROR
// before disconnecting (per the standardized error path).
func (h *Handler) OnConnect(ctx context.Context, s *socket.Socket) {
	// Step 1 — extract session id.
	sessionID, found := h.extractor.Extract(s)
	if !found {
		// TODO(observability): log "identify: no session id" at DEBUG.
		s.Disconnect(true)
		return
	}

	// Step 2 — load the session from Redis.
	session, found, err := h.reader.Read(ctx, sessionID)
	if err != nil {
		// Infrastructure failure (Redis down OR corrupt JSON).
		// Emit the standardized INTERNAL_SERVER_ERROR with empty
		// data, then disconnect. The client retries the connect.
		// TODO(observability): log err.
		_ = h.errors.EmitInternalError(ctx, string(s.Id()))
		s.Disconnect(true)
		return
	}
	if !found {
		// Session genuinely doesn't exist — expected on expired
		// sessions. Silent disconnect; no event.
		// TODO(observability): log "identify: session not found" at DEBUG.
		s.Disconnect(true)
		return
	}

	// Step 3 — store the session for the connection's lifetime.
	// Other event handlers read identity from here via
	// store.Get(socket.ID()). The disconnect hook in the permanent
	// connection handler calls store.Delete to prevent leaks.
	h.store.Set(string(s.Id()), session)
	// Step 4 — join the user's rooms. Room NAMES come from the
	// permanent room strategy (no hardcoded strings here). Using
	// the direct socket.Join primitive — distinct from the
	// port.RoomJoiner used by chatjoin-style flows; the at-connect
	// case is the socket joining ITS OWN membership, which the
	// direct call handles without the server-side broadcast
	// operator dance.
	s.Join(socket.Room(room.UserPersonal(session.UserID)))
	s.Join(socket.Room(room.UserDevice(session.UserID, session.DeviceID)))

	// Step 5 — emit IDENTIFY_ACK LAST.
	//
	// Wire shape matches every other server→client frame: emit on
	// the fixed event.MessageChannel ("message") with a
	// response.Success envelope ({event, status, data}). The
	// payload carries only profile.id; the rest of UserSessionData
	// is server-internal and never crosses the wire.
	ack := IdentifyAckData{
		Profile: IdentifyAckProfile{ID: session.UserID},
		Enc: IdentifyAckEnc{
			// TODO(e2ee): real ephemeral key material when the
			// encryption handshake lands. Empty strings on purpose.
			ServerEphPub: "",
			IVPrefix4:    "",
			Salt:         "",
		},
		Config: IdentifyAckConfig{
			Timestamp:                     time.Now().Unix(),
			HeartbeatIntervalMilliSeconds: identifyHeartbeatIntervalMs,
			MaxReconnects:                 identifyMaxReconnects,
			ReconnectIntervalSeconds:      identifyReconnectIntervalSecs,
		},
	}
	if err := s.Emit(event.MessageChannel, response.Success(EventIdentifyAck, ack)); err != nil {
		// ACK emit failed (socket gone mid-flow). The session is
		// already stored and rooms joined; nothing to roll back.
		// The store.Delete will fire from the disconnect hook
		// when the library closes the dead connection.
		// TODO(observability): log emit failure.
		_ = err
	}
}
