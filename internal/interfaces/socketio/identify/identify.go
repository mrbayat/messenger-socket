// Package identify implements the client-initiated IDENTIFY event
// handler. The client emits IDENTIFY after connecting; the gateway
// replies with IDENTIFY_ACK (protocol config, the user's other device
// ids and chat states) and kicks off connect-time presence / sync side
// effects.
//
// IDENTIFY does not authenticate. hello.OnConnect builds the session
// from the gateway-injected JWT headers, stores it and joins the rooms;
// the per-event auth middleware re-validates it on every event.
// IDENTIFY only READS the stored session.
//
// Flow on inbound IDENTIFY event:
//
//  1. Parse and validate the payload; invalid → BAD_REQUEST + disconnect.
//  2. Read the stored session and set its Active flag from appState;
//     a missing session → disconnect.
//  3. Track the device of a mobile (admin) session.
//  4. Fetch the user's other device ids and chat states in parallel.
//  5. Emit IDENTIFY_ACK; failure → disconnect.
//  6. If foreground, publish device-online on NATS.
//  7. Bootstrap the per-user cache and run the device-sync hook.
package identify

import (
	"context"
	"log/slog"
	"sync"

	"github.com/matfagroup/otelkit/logkit"
	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	devicesyncsvc "socket-gateway-service/internal/application/service/devicesync"
	"socket-gateway-service/internal/application/service/groupinfo"
	"socket-gateway-service/internal/application/service/usercachebootstrap"
	"socket-gateway-service/internal/application/service/userdevicequery"
	"socket-gateway-service/internal/application/socketsession"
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

// Handler implements handler.Registrar for the IDENTIFY event.
// Stateless beyond its injected dependencies; safe for concurrent
// use across connected sockets.
type Handler struct {
	store           socketsession.SocketSessionStore // populated by hello.OnConnect
	dispatch        dispatcher.Dispatcher
	errors          domainsocketio.SocketErrorResponder
	publisher       port.Publisher
	onlineSubject   DeviceOnlineSubject
	async           port.AsyncRunner
	bootstrap       usercachebootstrap.UserCacheBootstrapService
	userDeviceQuery userdevicequery.UserDeviceQueryService
	chatStates      port.ChatStateClient
	groups          groupinfo.GroupInfoService
	sync            *devicesyncsvc.Service
	ackCfg          AckConfig
}

// DeviceOnlineSubject is the NATS subject used to publish device-online
// events at IDENTIFY. Typed at the composition root from
// NATS_SUBJECT_DEVICE_ONLINE so the handler never imports config.
type DeviceOnlineSubject string

// NewHandler wires the handler from its dependencies.
func NewHandler(
	store socketsession.SocketSessionStore,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	publisher port.Publisher,
	onlineSubject DeviceOnlineSubject,
	async port.AsyncRunner,
	bootstrap usercachebootstrap.UserCacheBootstrapService,
	userDeviceQuery userdevicequery.UserDeviceQueryService,
	chatStates port.ChatStateClient,
	groups groupinfo.GroupInfoService,
	sync *devicesyncsvc.Service,
	ackCfg AckConfig,
) *Handler {
	return &Handler{
		store:           store,
		dispatch:        dispatch,
		errors:          errors,
		publisher:       publisher,
		onlineSubject:   onlineSubject,
		async:           async,
		bootstrap:       bootstrap,
		userDeviceQuery: userDeviceQuery,
		chatStates:      chatStates,
		groups:          groups,
		sync:            sync,
		ackCfg:          ackCfg,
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
				// WithErrorRecovery already surfaced INTERNAL_SERVER_ERROR.
				// Close the socket so a failed IDENTIFY never leaves a
				// connected-but-unidentified socket. Handled failures
				// disconnect inline and return nil, so they don't reach here.
				s.Disconnect(true)
			}
			return nil
		}
		opts := []wskit.SpanOption{wskit.WithConnectionID(socketID)}
		if session, ok := h.store.Get(socketID); ok && session.UserID != "" {
			opts = append(opts, wskit.WithUserID(session.UserID))
		}
		_ = wskit.HandleInbound(context.Background(), h.Event(), run, opts...)
	})
}

// handleWith returns the per-event handler closure. It returns nil for
// every handled outcome (each failure disconnects the socket) and
// non-nil only for an unexpected failure, which the wrapper surfaces
// as INTERNAL_SERVER_ERROR.
func (h *Handler) handleWith(s *socket.Socket) socketiohandler.HandlerFunc {
	return func(ctx context.Context, socketID string, args []any) error {
		payload, active, ok := parsePayload(args)
		if !ok {
			_ = h.errors.EmitBadRequest(ctx, socketID)
			s.Disconnect(true)
			return nil
		}

		// A missing session can't happen (OnConnect stores it and the auth
		// middleware gates IDENTIFY on it); disconnect defensively.
		session, ok := h.store.Get(socketID)
		if !ok {
			s.Disconnect(true)
			return nil
		}
		// Set before the ACK so a concurrent HEARTBEAT sees the right
		// Active flag; IDENTIFY is its first authoritative value.
		if _, found := h.store.SetActive(socketID, active); !found {
			s.Disconnect(true)
			return nil
		}

		// Both are fail-soft: the ACK ships with [] rather than failing an
		// already-established session.
		var (
			devices        []string
			chatStates     []IdentifyAckChatState
			chatStatesNext int64
			wg             sync.WaitGroup
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			devices = fetchOtherDevices(ctx, h.userDeviceQuery, session.UserID, session.DeviceID)
		}()
		go func() {
			defer wg.Done()
			chatStates, chatStatesNext = fetchChatStates(ctx, h.chatStates, session.UserID, payload.ChatStatesUpdatedAfterMs)
		}()
		wg.Wait()

		ack := h.buildAck(session.UserID, devices, chatStates, chatStatesNext)
		if err := h.dispatch.EmitLocal(ctx, socketID, response.Success(EventIdentifyAck, ack)); err != nil {
			// The socket is gone: skip device-online (no point announcing a
			// device we can't reach). Disconnect no-ops on a closed socket
			// but keeps "every failure disconnects" uniform.
			slog.WarnContext(ctx, "identify: ack emit failed", slog.String("socket_id", socketID), slog.Any("err", err), logkit.Component("identify"))
			s.Disconnect(true)
			return nil
		}

		// A background IDENTIFY (mobile keep-alive socket) stays registered
		// for delivery but must NOT flip the user online in presence.
		if active {
			h.publishDeviceOnline(ctx, session)
		}

		// Fire-and-forget: the service submits its own task to the bounded
		// async pool, so the ACK latency is unaffected; the next IDENTIFY
		// retries any failure.
		h.bootstrap.Bootstrap(ctx, session.UserID)

		// Same version-gated group:list flow, off the hot path. Emits
		// group:list:ack when the read succeeds; failures retry on next
		// IDENTIFY.
		clientGroupVersion := payload.GroupVersion
		userID := session.UserID
		h.async.Run(func(taskCtx context.Context) {
			h.syncUserGroups(taskCtx, socketID, userID, clientGroupVersion)
		})

		_ = h.sync.OnIdentify(ctx, socketID, session.DeviceID, payload.LastDeviceEventSeq)
		return nil
	}
}
