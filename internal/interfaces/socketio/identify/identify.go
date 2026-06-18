// Package identify implements a TEMPORARY client-initiated
// session-resolution event handler. The client emits IDENTIFY
// after connecting; the gateway validates the session and replies
// with IDENTIFY_ACK.
//
// Removability: deleting this package + removing identifyhandler
// from the registrars slice (provideRegistrars) + removing IDENTIFY
// from the auth middleware's allow-list = feature gone. The
// permanent internal/application/socketsession package
// (SessionExtractor, SocketSessionStore, SessionReader, the auth
// validator) STAYS — real auth will use it unchanged.
//
// Flow on inbound IDENTIFY event:
//
//  1. Extract session id from the handshake (auth → cookie). The
//     handshake doesn't change for the connection's lifetime, so
//     the extraction happens once per connection at Bind time and
//     is closure-captured by the per-event handler.
//
//  2. Missing → emit ACCESS_DENIED, return. (The client can
//     reconnect with proper handshake auth.)
//
//  3. Read full session from Redis.
//     - infra error → return non-nil → WithErrorRecovery emits
//     INTERNAL_SERVER_ERROR.
//     - not-found → emit ACCESS_DENIED, return.
//
//  4. Store session in the PERMANENT SocketSessionStore. After
//     this point, the auth middleware's per-event Redis check
//     finds a stored session and validates against Redis on
//     every subsequent event.
//
//  5. Join the user's personal + device rooms via the room
//     joiner port. Failure → return non-nil → INTERNAL_SERVER_ERROR.
//
//  6. Emit IDENTIFY_ACK on the standardized "message" channel
//     with the success envelope.
//
// Allow-list integration: the auth middleware (registrar.go's
// s.Use) gates EVERY event behind a valid SocketSessionStore
// entry. IDENTIFY is the event that POPULATES the store — so it
// must be allow-listed (bypass auth) to be reachable on a fresh
// connection. The allow-list lives in the middleware and
// references this package's EventIdentify constant.
//
// TODO(cleanup): remove this package when real authentication
// replaces it.
package identify

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"time"

	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/adminonlinedevice"
	devicesyncsvc "socket-gateway-service/internal/application/service/devicesync"
	"socket-gateway-service/internal/application/service/devicesyncsession"
	"socket-gateway-service/internal/application/service/usercachebootstrap"
	"socket-gateway-service/internal/application/service/userdevicequery"
	"socket-gateway-service/internal/application/service/useronlinedevices"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat/room"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/presence"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
	"socket-gateway-service/pkg/logger"
)

// EventIdentify is the inbound client event name; EventIdentifyAck
// is the outbound success acknowledgement. Both constants are LOCAL
// to this package — when the feature is removed, the constants go
// with it (instead of polluting the permanent event-constants file
// in internal/domain/event/).
const (
	EventIdentify    = "IDENTIFY"
	EventIdentifyAck = "IDENTIFY_ACK"
)

// Static config values returned in IDENTIFY_ACK.config. Per spec.
// Pure protocol constants — the gateway does NOT act on them
// itself; the client uses them to drive its own heartbeat /
// reconnect behaviour.
const (
	// Heartbeat jitter bounds in milliseconds, INCLUSIVE. A random
	// value in [heartbeatJitterMinMs, heartbeatJitterMaxMs] is ADDED
	// to the (env-configured) base interval per IDENTIFY_ACK so a wave
	// of clients that connected together don't align their heartbeat
	// ticks onto the same instant (thundering-herd spread). With a
	// 30000ms base the emitted heartbeatIntervalMilliSeconds lands in
	// [30100, 30999].
	heartbeatJitterMinMs = 100
	heartbeatJitterMaxMs = 999
)

// AckConfig is the env-sourced IDENTIFY_ACK config block — the
// client's connection-lifecycle tuning. Injected as ONE value so the
// interfaces-layer handler stays free of the infrastructure config
// package; the composition root's provideIdentifyAckConfig maps
// config.IdentifyConfig onto it.
//
// HeartbeatIntervalMs is the BASE interval; the handler adds a fixed
// [100,999]ms jitter at emit time (see heartbeatIntervalWithJitterMs).
// The remaining fields are passed through to the wire verbatim — they
// describe the client's reconnect backoff policy and the gateway does
// not act on them itself.
type AckConfig struct {
	HeartbeatIntervalMs int
	InitialDelayMs      int
	MaxDelayMs          int
	BackoffMultiplier   float64
	JitterPercentage    int
	MaxAttempts         int
}

// heartbeatIntervalWithJitterMs returns the env-configured base
// heartbeat interval plus a random jitter in [heartbeatJitterMinMs,
// heartbeatJitterMaxMs] (inclusive). math/rand/v2's top-level
// generator is auto-seeded and safe for concurrent use, so no per-call
// seeding is needed.
func (h *Handler) heartbeatIntervalWithJitterMs() int {
	span := heartbeatJitterMaxMs - heartbeatJitterMinMs + 1 // 900 possible values
	return h.ackCfg.HeartbeatIntervalMs + heartbeatJitterMinMs + rand.IntN(span)
}

// IdentifyAckProfile carries the only piece of session data that
// crosses the wire — the user id. The full UserSessionData has
// Role, IPAddress, etc., all of which are SERVER-INTERNAL. Only
// UserID is exposed.
type IdentifyAckProfile struct {
	ID string `json:"id"`
}

// IdentifyAckSocketConfig carries protocol-tuning constants the client
// uses to drive its connection lifecycle: the heartbeat cadence and the
// reconnect backoff policy. All values are env-sourced (see
// config.IdentifyConfig) except heartbeatIntervalMilliSeconds, which is
// the env base plus per-ack jitter.
type IdentifyAckSocketConfig struct {
	Timestamp                     int64   `json:"timestamp"`
	HeartbeatIntervalMilliSeconds int     `json:"heartbeatIntervalMilliSeconds"`
	InitialDelayMilliseconds      int     `json:"initialDelayMilliseconds"`
	MaxDelayMilliseconds          int     `json:"maxDelayMilliseconds"`
	BackoffMultiplier             float64 `json:"backoffMultiplier"`
	JitterPercentage              int     `json:"jitterPercentage"`
	MaxAttempts                   int     `json:"maxAttempts"`
}

// IdentifyAckConfig is the IDENTIFY_ACK config block. It namespaces the
// socket protocol-tuning constants under a "socket" key, leaving room
// for sibling config groups to land alongside it later.
type IdentifyAckConfig struct {
	Socket IdentifyAckSocketConfig `json:"socket"`
}

// IdentifyAckData is the data block of the IDENTIFY_ACK envelope.
// The full wire shape (matching every other server→client frame
// in this gateway) is response.Success(EventIdentifyAck, IdentifyAckData):
//
//	{
//	  "event": "IDENTIFY_ACK",
//	  "status": "success",
//	  "data": {
//	    profile: { id: ... },
//	    config: { socket: { ... } },
//	    devices: [...]
//	  }
//	}
//
// Devices is the SAME shape as GET_MY_DEVICES_ACK's data.devices —
// the OTHER device IDs of the connected user (current device
// excluded). Sourced from UserDeviceQueryService.GetOtherUserDeviceIDs;
// empty array on cache miss + gRPC failure or single-device user.
// Inlining it here saves the client a round-trip on connect.
//
// REMOVED: the prior `enc` field (IdentifyAckEnc — placeholder
// {serverEphPub, ivPrefix4, salt} for a future encryption
// handshake) is gone. If the e2ee handshake lands, add the field
// back here (and a sibling type) at that point with real key
// material; do NOT re-introduce empty placeholders.
type IdentifyAckData struct {
	Profile IdentifyAckProfile `json:"profile"`
	Config  IdentifyAckConfig  `json:"config"`
	Devices []string           `json:"devices"`
}

// Handler implements handler.Registrar for the IDENTIFY event.
// Stateless beyond its injected dependencies; safe for concurrent
// use across connected sockets.
//
// Dependencies (all PERMANENT; survive this package's removal):
//   - extractor — handshake session-id extraction.
//   - reader    — Redis-backed session reader.
//   - store     — per-socket session store (populated here, read
//     by the auth middleware on every subsequent event).
//   - emit      — outbound emit port for IDENTIFY_ACK on the
//     standardized "message" channel.
//   - rooms     — room-membership port; this handler does NOT call
//     socket.Join directly because the handler body
//     receives socketID rather than *socket.Socket
//     (the existing project convention for event
//     handlers — same pattern as chatjoin).
//   - errors    — centralised SocketErrorResponder (BAD_REQUEST /
//     ACCESS_DENIED / INTERNAL_SERVER_ERROR paths).
type Handler struct {
	extractor       socketsession.SessionExtractor
	reader          socketsession.SessionReader
	store           socketsession.SocketSessionStore
	emit            port.Emitter
	rooms           port.RoomJoiner
	errors          domainsocketio.SocketErrorResponder
	presenceCli     port.UserPresenceClient
	async           port.AsyncRunner
	bootstrap       usercachebootstrap.UserCacheBootstrapService
	userDeviceQuery userdevicequery.UserDeviceQueryService
	onlineDevices   useronlinedevices.UserOnlineDevicesService
	adminDevices    adminonlinedevice.AdminOnlineDeviceService
	syncSessions    *devicesyncsession.Manager
	sync            *devicesyncsvc.Service
	ackCfg          AckConfig
}

// NewHandler wires the handler from its dependencies. presenceCli +
// async drive the post-ACK DeviceHeartbeat ping so the presence
// service learns about the device at connect time. bootstrap drives
// the per-user cache-warmup: it checks each registered warmup cache
// and publishes a Kafka populate-request for any that's missing,
// all detached from the IDENTIFY_ACK latency path. onlineDevices
// is the gateway's Redis-backed currently-connected-devices SET
// (added on IDENTIFY, removed on disconnect; see
// useronlinedevices package).
func NewHandler(
	extractor socketsession.SessionExtractor,
	reader socketsession.SessionReader,
	store socketsession.SocketSessionStore,
	emit port.Emitter,
	rooms port.RoomJoiner,
	errors domainsocketio.SocketErrorResponder,
	presenceCli port.UserPresenceClient,
	async port.AsyncRunner,
	bootstrap usercachebootstrap.UserCacheBootstrapService,
	userDeviceQuery userdevicequery.UserDeviceQueryService,
	onlineDevices useronlinedevices.UserOnlineDevicesService,
	adminDevices adminonlinedevice.AdminOnlineDeviceService,
	syncSessions *devicesyncsession.Manager,
	sync *devicesyncsvc.Service,
	ackCfg AckConfig,
) *Handler {
	return &Handler{
		extractor:       extractor,
		reader:          reader,
		store:           store,
		emit:            emit,
		rooms:           rooms,
		errors:          errors,
		presenceCli:     presenceCli,
		async:           async,
		bootstrap:       bootstrap,
		userDeviceQuery: userDeviceQuery,
		onlineDevices:   onlineDevices,
		adminDevices:    adminDevices,
		syncSessions:    syncSessions,
		sync:            sync,
		ackCfg:          ackCfg,
	}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return EventIdentify }

// Bind installs the IDENTIFY listener on s.
//
// The session id is extracted from the handshake ONCE here, at
// bind time. The handshake (auth payload + headers) doesn't change
// for the connection's lifetime, so re-extracting per-event would
// be redundant work. The extracted value is closure-captured by
// the per-event handler. A missing handshake session is allowed
// at bind time — the per-event handler treats empty sessionID as
// ACCESS_DENIED.
//
// Wrapped by WithErrorRecovery so panics / unexpected non-nil
// returns surface as INTERNAL_SERVER_ERROR on the standardized
// error channel.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	sessionID, _ := h.extractor.Extract(s)
	wrapped := socketiohandler.WithErrorRecovery(
		h.handleWith(s, sessionID),
		h.errors,
		h.Event(),
	)
	s.On(h.Event(), func(args ...any) {
		if err := wrapped(context.Background(), socketID, args); err != nil {
			// Infra error / panic: WithErrorRecovery already surfaced
			// INTERNAL_SERVER_ERROR. Close the socket so a failed
			// IDENTIFY never leaves a connected-but-unauthenticated
			// socket. The handled-failure paths (BAD_REQUEST /
			// ACCESS_DENIED) disconnect inline inside handleWith and
			// return nil, so they don't reach here.
			s.Disconnect(true)
		}
	})
}

// handleWith returns the per-event handler closure with the
// connection's handshake-derived sessionID captured. The closure
// signature matches socketiohandler.HandlerFunc so it composes
// with WithErrorRecovery.
//
// Returns nil for every HANDLED outcome (success, missing session,
// expired session); returns non-nil for genuinely unexpected
// failures (Redis down, room-join failure) so the wrapper surfaces
// INTERNAL_SERVER_ERROR.
//
// Every FAILURE outcome disconnects the socket after responding: the
// handled-failure paths (BAD_REQUEST / ACCESS_DENIED) emit their
// envelope and call s.Disconnect(true) inline before returning nil;
// the infra paths return non-nil and are disconnected by the Bind
// closure. A failed IDENTIFY never leaves a live socket.
func (h *Handler) handleWith(s *socket.Socket, sessionID string) socketiohandler.HandlerFunc {
	return func(ctx context.Context, socketID string, args []any) error {
		// PHASE 3: decode the inbound payload. Empty payload (legacy
		// clients pre-Phase-3) decodes as lastDeviceEventSeq=0 →
		// every prior event is treated as a missed event during the
		// sync check. Negative values are invalid and rejected
		// (BAD_REQUEST). The handshake-derived sessionID stays the
		// auth path; this payload contributes only to the sync cursor.
		fmt.Println("11111111111111")
		payload, decodeOK := decodeIdentifyPayload(args)
		if !decodeOK {
			_ = h.errors.EmitBadRequest(ctx, socketID)
			s.Disconnect(true)
			return nil
		}
		fmt.Println("222222222222", payload)
		if payload.LastDeviceEventSeq < 0 {
			_ = h.errors.EmitBadRequest(ctx, socketID)
			s.Disconnect(true)
			return nil
		}
		// Step 1 — handshake must have carried a session id. The
		// previous HELLO phase's silent-disconnect on missing
		// session was correct for a connect-hook; for an event,
		// the standardized response is ACCESS_DENIED.
		if sessionID == "" {
			// TODO(observability): log "identify: no handshake session" at DEBUG.
			_ = h.errors.EmitAccessDenied(ctx, socketID)
			s.Disconnect(true)
			return nil
		}

		// Step 2 — load the session from Redis. SessionReader's
		// three-value return keeps "infra error" and "not found"
		// distinct:
		//   err != nil          → INTERNAL_SERVER_ERROR (return non-nil).
		//   found == false      → ACCESS_DENIED (revoked / expired).
		//   found == true       → proceed.
		fmt.Println("333333333333", sessionID)
		session, found, err := h.reader.Read(ctx, sessionID)
		if err != nil {
			// TODO(observability): log err.
			return fmt.Errorf("identify: read session: %w", err)
		}
		if !found {
			// TODO(observability): log "identify: session not found" at DEBUG.
			_ = h.errors.EmitAccessDenied(ctx, socketID)
			s.Disconnect(true)
			return nil
		}

		// Step 3 — store the session for the connection's lifetime.
		// AFTER this call, the auth middleware's per-event
		// validation finds a stored session and gates subsequent
		// events against the Redis copy.
		h.store.Set(socketID, session)

		// Step 3.5 (Phase 3) — initialize the per-device sync
		// runtime state. Starts at StateNormal; the sync hook
		// (Step 8) flips to StateSyncing synchronously if a
		// replay is required. Initialization MUST happen before
		// any room-join (joining the device-event room makes the
		// socket reachable from the substrate's emit path; a
		// dispatch arriving between join and Initialize would
		// find no runtime state and fall through to direct emit
		// — harmless on this side, but Initialize is cheap, so
		// we do it first to keep the state model crisp).
		h.syncSessions.Initialize(session.DeviceID, socketID)

		// Step 4 — join the user's rooms via the room joiner port.
		// The joiner uses the broadcast-operator pattern (socketID
		// indirection) instead of direct socket.Join — matches the
		// established chatjoin / port.RoomJoiner convention.
		if err := h.rooms.Join(ctx, socketID, room.UserPersonal(session.UserID)); err != nil {
			return fmt.Errorf("identify: join personal room: %w", err)
		}
		if err := h.rooms.Join(ctx, socketID, room.UserDevice(session.UserID, session.DeviceID)); err != nil {
			return fmt.Errorf("identify: join device room: %w", err)
		}
		fmt.Println("444444444444")
		// Device-event substrate (Phase 1): join the slimmer
		// device-only room consumed by the EventDispatcher. Distinct
		// from room.UserDevice (which is user-prefixed); the new
		// dispatcher emits to deviceevent.DeviceRoom(deviceID) =
		// "device:{deviceID}".
		if err := h.rooms.Join(ctx, socketID, deviceevent.DeviceRoom(session.DeviceID)); err != nil {
			return fmt.Errorf("identify: join device-event room: %w", err)
		}

		// Step 4.4 — mark this device ONLINE in the gateway's
		// Redis-backed user-online-devices SET. FIRE-AND-FORGET via
		// the AsyncRunner: the handler submits the SADD task and
		// returns immediately, never waiting on the Redis round-trip.
		// Same async-publish discipline as the DeviceHeartbeat gRPC
		// call further below (Step 6) — best-effort connect-time
		// state propagation that must not block IDENTIFY_ACK
		// latency or affect the handler's success path.
		//
		// CAPTURE BY VALUE before the spawn (matches the
		// DeviceHeartbeat goroutine below). The closure receives
		// the runner's taskCtx — a fresh background-derived
		// context with the runner's per-task timeout. The handler's
		// ctx MUST NOT be captured: the disconnect from the
		// handler's lifetime would Cancel mid-Redis.
		//
		// FAILURE: logged WARN inside the goroutine + swallowed.
		// The user-online registry is gateway-ephemeral; a single
		// missed SADD is recovered on the next IDENTIFY. DISTINCT
		// from the UserDeviceQueryService HASH at keys.UserDevices
		// — that's registration truth; this is connection truth.
		addUserID := session.UserID
		addDeviceID := session.DeviceID
		onlineDevs := h.onlineDevices
		h.async.Run(func(taskCtx context.Context) {
			if err := onlineDevs.AddDevice(taskCtx, addUserID, addDeviceID); err != nil {
				logger.Warn("identify: AddDevice failed (best-effort; fire-and-forget)",
					"user_id", addUserID,
					"device_id", addDeviceID,
					"err", err,
				)
			}
		})

		// Step 4.45 — ADMIN sessions only: record the device this
		// admin is connected on in the admin-online-device key (SET
		// with a 30-minute TTL). Gated on the session role so a
		// non-admin IDENTIFY does zero extra Redis work. Same
		// fire-and-forget discipline as Step 4.4: submit the SET and
		// return immediately, capture identity by value, never block
		// IDENTIFY_ACK; the disconnect handler clears the key on a
		// graceful close and the TTL reaps it on an ungraceful one.
		if session.IsAdmin() {
			adminDevs := h.adminDevices
			h.async.Run(func(taskCtx context.Context) {
				if err := adminDevs.Track(taskCtx, addUserID, addDeviceID); err != nil {
					logger.Warn("identify: admin Track failed (best-effort; fire-and-forget)",
						"user_id", addUserID,
						"device_id", addDeviceID,
						"err", err,
					)
				}
			})
		}
		fmt.Println("555555555")
		// Step 4.5 — fetch the user's OTHER device IDs to inline in
		// the IDENTIFY_ACK. Same call (and same shape) as
		// GET_MY_DEVICES_ACK so the client can avoid a round-trip
		// on connect. SYNCHRONOUS by design: the device list ships
		// inside the ACK payload, so it has to be resolved before
		// the emit.
		//
		// Cost: cache hit → 1 EXISTS + 1 HGETALL (sub-ms). Cache
		// miss → adds one resilient gRPC call to signal-keys-
		// service. Acceptable: this is the once-per-connect path,
		// and the cache stays warm after the first IDENTIFY.
		//
		// As a side effect, this call hydrates the cache —
		// superseding the prior fire-and-forget
		// EnsureUserDevicesCached (Step 7.5), which was removed.
		//
		// Failure policy: GetOtherUserDeviceIDs throws only on
		// Redis-transport failure; gRPC failures + empty users
		// already resolve to [] inside the service. Even Redis
		// failure here is degraded to an empty list rather than
		// failing IDENTIFY — the device list is informational, not
		// auth-critical, and a session that already loaded
		// successfully in Step 2 deserves to complete.
		otherDevices, err := h.userDeviceQuery.GetOtherUserDeviceIDs(ctx, session.UserID, session.DeviceID)
		if err != nil {
			logger.Warn("identify: device list fetch failed; degrading IDENTIFY_ACK to empty devices",
				"user_id", session.UserID, "device_id", session.DeviceID, "err", err)
			otherDevices = []string{}
		}
		if otherDevices == nil {
			otherDevices = []string{}
		}
		fmt.Println("666666666")
		// Step 5 — emit IDENTIFY_ACK LAST. Wire shape matches every
		// other server→client frame: emit via port.Emitter on the
		// fixed event.MessageChannel ("message") with a
		// response.Success envelope. The payload carries only
		// profile.id (the rest of UserSessionData is server-internal)
		// plus the other-devices list resolved in Step 4.5.
		ack := IdentifyAckData{
			Profile: IdentifyAckProfile{ID: session.UserID},
			Config: IdentifyAckConfig{
				Socket: IdentifyAckSocketConfig{
					Timestamp:                     time.Now().Unix(),
					HeartbeatIntervalMilliSeconds: h.heartbeatIntervalWithJitterMs(),
					InitialDelayMilliseconds:      h.ackCfg.InitialDelayMs,
					MaxDelayMilliseconds:          h.ackCfg.MaxDelayMs,
					BackoffMultiplier:             h.ackCfg.BackoffMultiplier,
					JitterPercentage:              h.ackCfg.JitterPercentage,
					MaxAttempts:                   h.ackCfg.MaxAttempts,
				},
			},
			Devices: otherDevices,
		}

		fmt.Println("7777777777")

		if err := h.emit.EmitToSocket(ctx, socketID, response.Success(EventIdentifyAck, ack)); err != nil {
			// ACK emit failed (socket gone mid-flow). Store.Set
			// + room.Join already happened; the disconnect hook
			// in registrar.go will fire store.Delete when the
			// library closes the dead connection. Skip the
			// background DeviceHeartbeat: no point telling the
			// presence service the device is alive when we just
			// failed to talk to it.
			// TODO(observability): log + metric.
			fmt.Fprintf(os.Stderr, "identify: ack emit failed: socket=%s err=%v\n", socketID, err)
			// The socket is already gone (emit failed); Disconnect(true)
			// no-ops on an already-closed socket but keeps the
			// "every failure disconnects" invariant uniform.
			s.Disconnect(true)
			return nil
		}

		// Step 6 — ACK delivered. Fire DeviceHeartbeat in the
		// background so the presence service registers this device
		// immediately instead of waiting for the client's first
		// HEARTBEAT event ~30s later. Same discipline as the
		// heartbeat use case:
		//   - capture identity into locals BEFORE submitting; the
		//     closure must not read session state again (the socket
		//     could disconnect + store.Delete could race the worker).
		//   - the closure receives taskCtx from the runner — a fresh
		//     background-derived context with the runner's per-task
		//     timeout. ctx (this scope) dies the moment the handler
		//     returns; capturing it would cancel the gRPC call.
		//   - gRPC failure is swallowed (logged, not propagated);
		//     the client's first HEARTBEAT will retry naturally.
		userID := session.UserID
		deviceID := session.DeviceID
		sessID := session.SessionID
		timestampMS := time.Now().UnixMilli()

		cli := h.presenceCli
		h.async.Run(func(taskCtx context.Context) {
			req := presence.DeviceHeartbeatRequest{
				UserID:      userID,
				DeviceID:    deviceID,
				SessionID:   sessID,
				TimestampMS: timestampMS,
			}
			if _, err := cli.DeviceHeartbeat(taskCtx, req); err != nil {
				// TODO(observability): structured log + metric
				// (gRPC code label). Best-effort: the next
				// HEARTBEAT IS the retry.
				logger.Warn("identify: gRPC DeviceHeartbeat failed",
					"user_id", userID, "device_id", deviceID, "err", err)
			}
		})

		// Step 7 — kick off per-user cache warmup. Fire-and-forget:
		// the service submits its own task to the bounded async
		// pool and returns immediately, so IDENTIFY_ACK latency is
		// unaffected. Any missing warmup cache triggers a Kafka
		// populate-request to the cache's owner service. Failures
		// inside the bootstrap don't surface here — the next
		// IDENTIFY retries.
		h.bootstrap.Bootstrap(ctx, userID)

		// (The former Step 7.5 fire-and-forget device-cache
		// hydration was removed: the synchronous query in Step 4.5
		// already drives the EXISTS → on-miss-gRPC-hydrate →
		// re-EXISTS → HGETALL path as a side effect of fetching
		// the device list for the ACK.)

		// Step 8 (Phase 3) — sync hook. Compares the client's
		// lastDeviceEventSeq to the server's currentDeviceSeq;
		// if behind, flips device state to StateSyncing
		// SYNCHRONOUSLY (BEFORE any await) so concurrent
		// realtime dispatches buffer, then emits the first
		// DEVICE_EVENT_BATCH. Client drives subsequent pages
		// via DEVICE_SYNC_NEXT.
		fmt.Println("777777777")
		_ = h.sync.OnIdentify(ctx, socketID, deviceID, payload.LastDeviceEventSeq)
		return nil
	}
}

// IdentifyPayload is the Phase 3 inbound shape. The client sends
// its highest-applied device_seq so the server can detect a
// missed-event gap and trigger replay.
//
// Empty payload (legacy pre-Phase-3 client) → LastDeviceEventSeq
// decodes as 0; the server treats the device as having missed
// everything and replays from the beginning of the device_events
// partition (bounded by the 1-year TTL set on the table).
type IdentifyPayload struct {
	LastDeviceEventSeq int64 `json:"lastDeviceEventSeq"`
}

// decodeIdentifyPayload parses args[0] into IdentifyPayload.
// Empty args (no payload sent) is NOT a decode failure — returns
// the zero value (LastDeviceEventSeq=0) + true. This preserves
// backward compatibility with pre-Phase-3 clients that send
// IDENTIFY with no body.
//
// A truthy args[0] that fails JSON unmarshal IS a decode failure
// (return false). The handler treats that as BAD_REQUEST.
func decodeIdentifyPayload(args []any) (IdentifyPayload, bool) {
	var p IdentifyPayload
	if len(args) == 0 || args[0] == nil {
		return p, true
	}
	switch v := args[0].(type) {
	case string:
		if v == "" {
			return p, true
		}
		if err := json.Unmarshal([]byte(v), &p); err != nil {
			return p, false
		}
		return p, true
	case []byte:
		if len(v) == 0 {
			return p, true
		}
		if err := json.Unmarshal(v, &p); err != nil {
			return p, false
		}
		return p, true
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return p, false
		}
		if err := json.Unmarshal(raw, &p); err != nil {
			return p, false
		}
		return p, true
	}
}

// Note: the inbound IDENTIFY payload is empty today — the handshake
// carries everything the handler needs. If a future product
// requirement adds a payload shape (e.g., a client-supplied
// sessionId override or e2ee key-exchange material), add a DTO +
// decode call inside handleWith above.
