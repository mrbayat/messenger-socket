package ws

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"

	"github.com/gorilla/websocket"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/domain/entity"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
	"github.com/matfa/api-gateway-websocket/internal/interfaces/ws/middleware"
)

// LifecycleHooks lets the application layer react to connection events
// without the transport package importing application-layer concretes.
// All hooks run synchronously on the transport goroutine; long-running
// work should be offloaded.
type LifecycleHooks struct {
	OnConnect    func(ctx context.Context, conn port.Connection)
	OnDisconnect func(conn port.Connection)
	OnFrame      FrameHandler
}

// Handler is the http.Handler that performs the WebSocket upgrade. It is
// constructed once at startup and reused for every incoming request.
type Handler struct {
	cfg      config.WebSocketConfig
	upgrader *websocket.Upgrader
	mw       middleware.Handler
	hooks    LifecycleHooks
	registry port.ConnectionRegistry
}

// NewHandler builds the upgrade handler. The middleware chain runs to
// completion before the upgrade is attempted; failures inside middleware
// terminate the request without taking the WebSocket up.
func NewHandler(
	cfg config.WebSocketConfig,
	authn port.Authenticator,
	registry port.ConnectionRegistry,
	hooks LifecycleHooks,
) *Handler {
	allowAny := cfg.AllowsAnyOrigin()
	allowList := make(map[string]struct{}, len(cfg.CORSAllowedOrigins))
	for _, o := range cfg.CORSAllowedOrigins {
		allowList[o] = struct{}{}
	}

	upg := &websocket.Upgrader{
		ReadBufferSize:   cfg.ReadBufferSize,
		WriteBufferSize:  cfg.WriteBufferSize,
		HandshakeTimeout: cfg.HandshakeTimeout,
		CheckOrigin: func(r *http.Request) bool {
			if allowAny {
				return true
			}
			origin := r.Header.Get("Origin")
			if origin == "" {
				return true // non-browser client
			}
			_, ok := allowList[origin]
			return ok
		},
	}

	h := &Handler{
		cfg:      cfg,
		upgrader: upg,
		hooks:    hooks,
		registry: registry,
	}
	h.mw = middleware.Chain(h.terminal, middleware.Auth(authn))
	return h
}

// ServeHTTP runs the middleware chain and, on success, upgrades to a
// WebSocket and starts the connection's read/write pumps.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	hc := &middleware.HandshakeContext{}
	if !h.mw(w, r, hc) {
		return
	}
	// terminal already performed the upgrade and returned ok=true; control
	// flows back here once the pumps have exited and the connection is
	// fully torn down.
}

// terminal is the inner handler that runs after every middleware accepted
// the request. It performs the actual upgrade.
func (h *Handler) terminal(w http.ResponseWriter, r *http.Request, hc *middleware.HandshakeContext) bool {
	ws, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		// Upgrader has already written the error response.
		return false
	}

	id := newConnectionID()
	conn := NewConnection(id, hc.Identity.UserID, ws, h.cfg, h.hooks.OnFrame, h.hooks.OnDisconnect)
	for k, v := range hc.Identity.Attributes {
		conn.SetAttribute(k, v)
	}

	if err := h.registry.Add(conn); err != nil {
		_ = conn.Close("registry rejected connection")
		return false
	}

	if h.hooks.OnConnect != nil {
		h.hooks.OnConnect(r.Context(), conn)
	}

	conn.Run(r.Context())
	return true
}

// newConnectionID returns a process-unique 16-byte random hex id (32 chars).
// 128 bits of entropy is overkill collision-wise but cheap and stable.
func newConnectionID() entity.ConnectionID {
	var buf [16]byte
	_, _ = rand.Read(buf[:])
	return entity.ConnectionID(hex.EncodeToString(buf[:]))
}
