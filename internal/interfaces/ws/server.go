package ws

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
)

// Server hosts the HTTP listener that exposes the WebSocket endpoint.
// The same server can host non-WS endpoints later (health, metrics) by
// adding routes to its mux.
type Server struct {
	app  config.AppConfig
	ws   config.WebSocketConfig
	http *http.Server
	mux  *http.ServeMux

	registry port.ConnectionRegistry
	once     sync.Once
}

// NewServer wires the upgrade handler onto WS_PATH and returns a Server
// ready to be started.
func NewServer(
	appCfg config.AppConfig,
	wsCfg config.WebSocketConfig,
	registry port.ConnectionRegistry,
	authn port.Authenticator,
	hooks LifecycleHooks,
) *Server {
	mux := http.NewServeMux()
	handler := NewHandler(wsCfg, authn, registry, hooks)
	mux.Handle(wsCfg.Path, handler)

	s := &Server{
		app:      appCfg,
		ws:       wsCfg,
		mux:      mux,
		registry: registry,
	}
	s.http = &http.Server{
		Addr:              net.JoinHostPort("", strconv.Itoa(appCfg.Port)),
		Handler:           mux,
		ReadHeaderTimeout: wsCfg.HandshakeTimeout,
	}
	return s
}

// Mux exposes the underlying ServeMux so additional routes (health,
// admin) can be registered before Start.
func (s *Server) Mux() *http.ServeMux { return s.mux }

// Start binds the listener and serves until ctx is cancelled. It returns
// nil on graceful shutdown.
func (s *Server) Start(ctx context.Context) error {
	errc := make(chan error, 1)
	go func() {
		err := s.http.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			errc <- err
			return
		}
		errc <- nil
	}()

	select {
	case <-ctx.Done():
		return s.shutdown()
	case err := <-errc:
		if err != nil {
			return fmt.Errorf("ws server: %w", err)
		}
		return nil
	}
}

// shutdown drains in-flight handshakes, closes existing connections, and
// stops the HTTP listener. Returns the http.Server.Shutdown error if any.
func (s *Server) shutdown() error {
	var shutdownErr error
	s.once.Do(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), s.ws.HandshakeTimeout)
		defer cancel()
		shutdownErr = s.http.Shutdown(shutdownCtx)

		// Forcibly close any connections that survived the HTTP drain — the
		// gorilla.Conn lives outside http.Server's tracked connections once
		// the upgrade completes.
		for _, c := range s.registry.All() {
			_ = c.Close("server shutting down")
		}
	})
	if shutdownErr != nil {
		return fmt.Errorf("ws server shutdown: %w", shutdownErr)
	}
	return nil
}

// Close is the idempotent shutdown entry point used by main / Wire cleanup.
func (s *Server) Close() error { return s.shutdown() }
