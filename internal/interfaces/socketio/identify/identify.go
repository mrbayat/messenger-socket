// Package identify implements the client-initiated IDENTIFY event
// handler. The client emits IDENTIFY after connecting; the gateway
// replies with IDENTIFY_ACK (protocol config + the user's other
// device ids) and kicks off connect-time presence / sync side effects.
//
// Authentication is no longer part of IDENTIFY. The session is built
// from the gateway-injected JWT headers at connect time by
// hello.OnConnect (which also stores it and joins the rooms), and the
// per-event auth middleware re-validates it on every event. IDENTIFY
// therefore just READS the already-stored session from the
// SocketSessionStore and does its ACK / presence / sync work.
//
// Flow on inbound IDENTIFY event:
//
//  1. Decode the inbound lastDeviceEventSeq payload (sync cursor).
//  2. Read the stored session (populated by hello.OnConnect). Missing
//     is a shouldn't-happen state — the socket is disconnected.
//  3. Mark the device online, track admin devices, fetch the user's
//     other device ids, emit IDENTIFY_ACK, publish device-online on
//     NATS, bootstrap the per-user cache, and run the device-sync hook.
package identify

import (
	"context"
	"encoding/json"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/matfagroup/otelkit/logkit"
	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/service/adminonlinedevice"
	devicesyncsvc "socket-gateway-service/internal/application/service/devicesync"
	messagestatequerysvc "socket-gateway-service/internal/application/service/messagestatequery"
	"socket-gateway-service/internal/application/service/usercachebootstrap"
	"socket-gateway-service/internal/application/service/userdevicequery"
	"socket-gateway-service/internal/application/service/useronlinedevices"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/presence"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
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
	HeartbeatIntervalMs     int
	InitialDelayMs          int
	MaxDelayMs              int
	BackoffMultiplier       float64
	JitterPercentage        int
	MaxAttempts             int
	ContactsMaxPhoneNumbers int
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
// Role, RealIP, etc., all of which are SERVER-INTERNAL. Only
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

// IdentifyAckContactsConfig is the contacts-sync advisory advertised
// on IDENTIFY_ACK.config.contacts. MaxPhoneNumbers is the max phone
// numbers the client may send in one contacts-sync request.
type IdentifyAckContactsConfig struct {
	MaxPhoneNumbers int `json:"maxPhoneNumbers"`
}

// IdentifyAckConfig is the IDENTIFY_ACK config block. It namespaces the
// socket protocol-tuning constants under a "socket" key and contacts-
// sync limits under "contacts".
type IdentifyAckConfig struct {
	Socket   IdentifyAckSocketConfig   `json:"socket"`
	Contacts IdentifyAckContactsConfig `json:"contacts"`
}

type IdentifyAckMessageState struct {
	ChatID             string `json:"chatId"`
	LastSeenMsgID      string `json:"lastSeenMsgId"`
	LastDeliveredMsgID string `json:"lastDeliveredMsgId"`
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
//	    config: { socket: { ... }, contacts: { maxPhoneNumbers } },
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
	Profile       IdentifyAckProfile        `json:"profile"`
	Config        IdentifyAckConfig         `json:"config"`
	Devices       []string                  `json:"devices"`
	MessageStates []IdentifyAckMessageState `json:"messageStates"`
}

// Handler implements handler.Registrar for the IDENTIFY event.
// Stateless beyond its injected dependencies; safe for concurrent
// use across connected sockets.
//
// Dependencies:
//   - store     — per-socket session store (populated by
//     hello.OnConnect at connect; read here).
//   - emit      — outbound emit port for IDENTIFY_ACK on the
//     standardized "message" channel.
//   - errors    — centralised SocketErrorResponder (BAD_REQUEST /
//     INTERNAL_SERVER_ERROR paths).
type Handler struct {
	store             socketsession.SocketSessionStore
	dispatch          dispatcher.Dispatcher
	errors            domainsocketio.SocketErrorResponder
	publisher         port.Publisher
	onlineSubject     DeviceOnlineSubject
	async             port.AsyncRunner
	bootstrap         usercachebootstrap.UserCacheBootstrapService
	userDeviceQuery   userdevicequery.UserDeviceQueryService
	messageStateQuery messagestatequerysvc.MessageStateQueryService
	onlineDevices     useronlinedevices.UserOnlineDevicesService
	adminDevices      adminonlinedevice.AdminOnlineDeviceService
	sync              *devicesyncsvc.Service
	ackCfg            AckConfig
}

// DeviceOnlineSubject is the NATS subject used to publish device-online
// events at IDENTIFY. Typed at the composition root from
// NATS_SUBJECT_DEVICE_ONLINE so the handler never imports config.
type DeviceOnlineSubject string

// NewHandler wires the handler from its dependencies. publisher +
// onlineSubject drive the post-ACK device-online NATS publish so the
// presence service learns about the device at connect time. bootstrap
// drives the per-user cache-warmup: it checks each registered warmup
// cache and publishes a Kafka populate-request for any that's missing,
// all detached from the IDENTIFY_ACK latency path. onlineDevices is the
// gateway's Redis-backed currently-connected-devices SET (added on
// IDENTIFY, removed on disconnect; see useronlinedevices package).
func NewHandler(
	store socketsession.SocketSessionStore,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	publisher port.Publisher,
	onlineSubject DeviceOnlineSubject,
	async port.AsyncRunner,
	bootstrap usercachebootstrap.UserCacheBootstrapService,
	userDeviceQuery userdevicequery.UserDeviceQueryService,
	messageStateQuery messagestatequerysvc.MessageStateQueryService,
	onlineDevices useronlinedevices.UserOnlineDevicesService,
	adminDevices adminonlinedevice.AdminOnlineDeviceService,
	sync *devicesyncsvc.Service,
	ackCfg AckConfig,
) *Handler {
	return &Handler{
		store:             store,
		dispatch:          dispatch,
		errors:            errors,
		publisher:         publisher,
		onlineSubject:     onlineSubject,
		async:             async,
		bootstrap:         bootstrap,
		userDeviceQuery:   userDeviceQuery,
		messageStateQuery: messageStateQuery,
		onlineDevices:     onlineDevices,
		adminDevices:      adminDevices,
		sync:              sync,
		ackCfg:            ackCfg,
	}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return EventIdentify }

// Bind installs the IDENTIFY listener on s.
//
// Wrapped by WithErrorRecovery so panics / unexpected non-nil
// returns surface as INTERNAL_SERVER_ERROR on the standardized
// error channel.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	wrapped := socketiohandler.WithErrorRecovery(
		h.handleWith(s),
		h.errors,
		h.Event(),
	)
	s.On(h.Event(), func(args ...any) {
		run := func(ctx context.Context) error {
			if err := wrapped(ctx, socketID, args); err != nil {
				// Infra error / panic: WithErrorRecovery already surfaced
				// INTERNAL_SERVER_ERROR. Close the socket so a failed
				// IDENTIFY never leaves a connected-but-unauthenticated
				// socket. The handled-failure paths (BAD_REQUEST /
				// ACCESS_DENIED) disconnect inline inside handleWith and
				// return nil, so they don't reach here.
				s.Disconnect(true)
			}
			return nil
		}
		if session, ok := h.store.Get(socketID); ok && session.UserID != "" {
			_ = wskit.HandleInbound(context.Background(), h.Event(), run, wskit.WithConnectionID(socketID), wskit.WithUserID(session.UserID))
			return
		}
		_ = wskit.HandleInbound(context.Background(), h.Event(), run, wskit.WithConnectionID(socketID))
	})
}

// handleWith returns the per-event handler closure. The closure
// signature matches socketiohandler.HandlerFunc so it composes with
// WithErrorRecovery.
//
// Returns nil for every HANDLED outcome; returns non-nil only for a
// genuinely unexpected failure so the wrapper surfaces
// INTERNAL_SERVER_ERROR. Failure outcomes disconnect the socket.
//
// The session was already built from the gateway-injected JWT headers,
// stored, and room-joined by hello.OnConnect at connect time, and the
// per-event auth middleware re-validated it before this handler ran.
// IDENTIFY only READS that stored session.
func (h *Handler) handleWith(s *socket.Socket) socketiohandler.HandlerFunc {
	return func(ctx context.Context, socketID string, args []any) error {
		// PHASE 3: decode the inbound payload. Empty payload (legacy
		// clients pre-Phase-3) decodes as lastDeviceEventSeq=0 →
		// every prior event is treated as a missed event during the
		// sync check. Negative values are invalid and rejected
		// (BAD_REQUEST).
		payload, decodeOK := decodeIdentifyPayload(args)
		if !decodeOK {
			_ = h.errors.EmitBadRequest(ctx, socketID)
			s.Disconnect(true)
			return nil
		}
		if payload.LastDeviceEventSeq < 0 {
			_ = h.errors.EmitBadRequest(ctx, socketID)
			s.Disconnect(true)
			return nil
		}
		// Read the session stored at connect time by hello.OnConnect.
		// A missing entry is a shouldn't-happen state (OnConnect
		// populates the store and the auth middleware gates IDENTIFY on
		// a valid session) — disconnect defensively so a socket without
		// a session never proceeds.
		session, ok := h.store.Get(socketID)
		if !ok {
			s.Disconnect(true)
			return nil
		}

		// Step 4.4 — mark this device ONLINE in the gateway's
		// Redis-backed user-online-devices SET. FIRE-AND-FORGET via
		// the AsyncRunner: the handler submits the SADD task and
		// returns immediately, never waiting on the Redis round-trip.
		// Best-effort connect-time state that must not block
		// IDENTIFY_ACK latency or affect the handler's success path.
		//
		// CAPTURE BY VALUE before the spawn. The closure receives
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
				slog.Warn("identify: AddDevice failed (best-effort; fire-and-forget)",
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
		if socketsession.IsMobile(session.Role) {
			adminDevs := h.adminDevices
			h.async.Run(func(taskCtx context.Context) {
				if err := adminDevs.Track(taskCtx, addUserID, addDeviceID); err != nil {
					slog.Warn("identify: admin Track failed (best-effort; fire-and-forget)",
						"user_id", addUserID,
						"device_id", addDeviceID,
						"err", err,
					)
				}
			})
		}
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
		var (
			otherDevices  []string
			messageStates []IdentifyAckMessageState
		)

		var wg sync.WaitGroup
		wg.Add(2)

		go func() {
			defer wg.Done()
			v, err := h.userDeviceQuery.GetOtherUserDeviceIDs(ctx, session.UserID, session.DeviceID)
			if err != nil {
				slog.Warn("identify: device list fetch failed; degrading IDENTIFY_ACK to empty devices",
					"user_id", session.UserID, "device_id", session.DeviceID, "err", err)
				otherDevices = []string{}
				return
			}
			if v == nil {
				v = []string{}
			}
			otherDevices = v
		}()

		go func() {
			defer wg.Done()
			states, err := h.messageStateQuery.GetMessageStates(ctx, session.UserID)
			if err != nil {
				slog.Warn("identify: message states fetch failed; degrading IDENTIFY_ACK to empty messageStates",
					"user_id", session.UserID, "device_id", session.DeviceID, "err", err)
				messageStates = []IdentifyAckMessageState{}
				return
			}
			if len(states) == 0 {
				messageStates = []IdentifyAckMessageState{}
				return
			}
			out := make([]IdentifyAckMessageState, 0, len(states))
			for _, s := range states {
				out = append(out, IdentifyAckMessageState{
					ChatID:             s.ChatID,
					LastSeenMsgID:      s.LastSeenMsgID,
					LastDeliveredMsgID: s.LastDeliveredMsgID,
				})
			}
			messageStates = out
		}()

		wg.Wait()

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
				Contacts: IdentifyAckContactsConfig{
					MaxPhoneNumbers: h.ackCfg.ContactsMaxPhoneNumbers,
				},
			},
			Devices:       otherDevices,
			MessageStates: messageStates,
		}

		if err := h.dispatch.EmitLocal(ctx, socketID, response.Success(EventIdentifyAck, ack)); err != nil {
			// ACK emit failed (socket gone mid-flow). Store.Set
			// + room.Join already happened; the disconnect hook
			// in registrar.go will fire store.Delete when the
			// library closes the dead connection. Skip the
			// device-online NATS publish: no point telling the
			// presence service the device is online when we just
			// failed to talk to it.
			// TODO(observability): log + metric.
			slog.WarnContext(ctx, "identify: ack emit failed", slog.String("socket_id", socketID), slog.Any("err", err), logkit.Component("identify"))
			// The socket is already gone (emit failed); Disconnect(true)
			// no-ops on an already-closed socket but keeps the
			// "every failure disconnects" invariant uniform.
			s.Disconnect(true)
			return nil
		}

		// Step 6 — ACK delivered. Publish device-online on NATS so the
		// presence service registers this device immediately at connect
		// time instead of waiting for the client's first HEARTBEAT
		// ~30s later. Publish is local/buffered; failures are logged
		// and swallowed — the client's first HEARTBEAT retries naturally.
		//
		// userAgent / ip populate the optional DeviceOnline fields. ip
		// is the authenticated real IP the gateway injected
		// (session.RealIP, from X-Real-Ip). userAgent is read from the
		// raw handshake User-Agent header. Either may be empty if the
		// upstream did not forward it; empty is a legitimate absent
		// value, not a placeholder.
		payloadOnline, err := json.Marshal(presence.DeviceOnline{
			UserID:    session.UserID,
			DeviceID:  session.DeviceID,
			UserAgent: handshakeUserAgent(s),
			IP:        session.RealIP,
		})
		if err != nil {
			slog.Warn("identify: marshal device-online failed",
				"user_id", session.UserID, "device_id", session.DeviceID, "err", err)
		} else if err := h.publisher.Publish(ctx, string(h.onlineSubject), payloadOnline); err != nil {
			// TODO(observability): structured log + metric.
			slog.Warn("identify: nats device-online publish failed",
				"subject", h.onlineSubject,
				"user_id", session.UserID,
				"device_id", session.DeviceID,
				"err", err)
		}

		userID := session.UserID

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
		// lastDeviceEventSeq to the server's currentDeviceSeq; if
		// behind, emits the first DEVICE_EVENT_BATCH (realtime
		// dispatches during replay are delivered directly — no
		// buffering). Client drives subsequent pages via
		// DEVICE_SYNC_NEXT.
		_ = h.sync.OnIdentify(ctx, socketID, session.DeviceID, payload.LastDeviceEventSeq)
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

// handshakeUserAgent returns the client's User-Agent from the raw
// WebSocket handshake headers, or "" if the handshake or header is
// absent (e.g. the upstream proxy did not forward it). The
// gateway-injected X-* claims don't carry a user agent, so this reads
// the standard HTTP User-Agent header from the upgrade request that the
// device-online NATS payload needs.
func handshakeUserAgent(s *socket.Socket) string {
	hs := s.Handshake()
	if hs == nil {
		return ""
	}
	return http.Header(hs.Headers).Get("User-Agent")
}
