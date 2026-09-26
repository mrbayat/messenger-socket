// Package socketio bootstraps the Socket.IO v4-compatible server
// (Engine.IO + Socket.IO protocol) and hosts it on an HTTP listener.
// Library: github.com/zishang520/socket.io/v2 — a faithful Go port of
// Socket.IO v4 with full protocol compatibility (handshake, namespaces,
// ack callbacks, Redis adapter), so vanilla JavaScript Socket.IO clients
// connect without any change to the client code.
package socketio

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"

	"github.com/matfagroup/otelkit/httpkit"
	eiotypes "github.com/zishang520/engine.io/v2/types"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/infrastructure/config"
)

// Server hosts the Socket.IO server on an HTTP listener. The Socket.IO
// library is mounted at the configured path; additional non-Socket.IO
// routes (health, metrics) can be registered on Mux() before Start.
type Server struct {
	io   *socket.Server
	opts socket.ServerOptionsInterface
	app  config.AppConfig
	sio  config.SocketIOConfig

	mux  *http.ServeMux
	http *http.Server
	once sync.Once
}

// NewServer wires the Socket.IO server with options derived from cfg and
// the supplied (optional) adapter constructor. Pass adapter=nil to keep
// the in-memory default adapter (single-instance only).
func NewServer(
	appCfg config.AppConfig,
	sioCfg config.SocketIOConfig,
	adapter socket.AdapterConstructor,
) *Server {
	opts := socket.DefaultServerOptions()
	opts.SetPath(sioCfg.Path)
	opts.SetPingInterval(sioCfg.PingInterval)
	opts.SetPingTimeout(sioCfg.PingTimeout)
	opts.SetMaxHttpBufferSize(sioCfg.MaxHTTPBufferSize)

	if sioCfg.WebSocketOnly {
		opts.SetTransports(eiotypes.NewSet("websocket"))
	}

	opts.SetCors(buildCorsOptions(sioCfg))

	if adapter != nil {
		opts.SetAdapter(adapter)
	}

	io := socket.NewServer(nil, opts)

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.Handle(sioCfg.Path, io.ServeHandler(nil))

	srv := &Server{
		io:   io,
		opts: opts,
		app:  appCfg,
		sio:  sioCfg,
		mux:  mux,
		http: &http.Server{
			Addr:              net.JoinHostPort("", strconv.Itoa(appCfg.Port)),
			Handler:           httpkit.Handler(mux),
			ReadHeaderTimeout: sioCfg.PingTimeout,
		},
	}
	return srv
}

// IO exposes the underlying Socket.IO server so handlers and emitters
// can register listeners or emit events.
func (s *Server) IO() *socket.Server { return s.io }

// Mux exposes the HTTP mux so non-Socket.IO routes can be added.
func (s *Server) Mux() *http.ServeMux { return s.mux }

// Start binds the listener and serves until ctx is cancelled. Returns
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
			return fmt.Errorf("socketio server: %w", err)
		}
		return nil
	}
}

// shutdown closes Socket.IO sockets, drains in-flight handshakes, and
// stops the HTTP listener. Returns the first non-nil error encountered.
func (s *Server) shutdown() error {
	var errOut error
	s.once.Do(func() {
		// Close Socket.IO first so connected clients receive a clean
		// disconnect frame before the HTTP listener vanishes underneath them.
		s.io.Close(nil)

		shutdownCtx, cancel := context.WithTimeout(context.Background(), s.sio.PingTimeout)
		defer cancel()
		if err := s.http.Shutdown(shutdownCtx); err != nil {
			errOut = fmt.Errorf("socketio http shutdown: %w", err)
		}
	})
	return errOut
}

// Close is the idempotent shutdown entry point used by main / Wire cleanup.
func (s *Server) Close() error { return s.shutdown() }

// buildCorsOptions translates the SocketIOConfig CORS settings into the
// Engine.IO-shaped Cors struct the library expects.
func buildCorsOptions(cfg config.SocketIOConfig) *eiotypes.Cors {
	c := &eiotypes.Cors{
		Credentials: cfg.CORSAllowCredentials,
	}
	if cfg.AllowsAnyOrigin() {
		c.Origin = "*"
		return c
	}
	// Library accepts string, []string, or a func; []string suits a static
	// allow-list cleanly.
	c.Origin = cfg.CORSAllowedOrigins
	return c
}
