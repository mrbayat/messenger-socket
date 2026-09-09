// Package manager owns the gateway's gRPC client connections. One
// *grpc.ClientConn per downstream service, created lazily on first Get
// and reused for the process lifetime. The manager is the central
// place where dial options, interceptors, and credentials get applied
// — service-specific clients (e.g. UserPresence) only depend on the
// resulting *grpc.ClientConn.
//
// Design choice: lazy connect.
//   - grpc.NewClient is non-blocking (since grpc-go 1.65), so eager vs
//     lazy is mostly a question of when to materialise the resolver
//     state. Lazy keeps boot fast and means an unreachable peer doesn't
//     block startup; the first RPC on that peer surfaces the error
//     with a clean DeadlineExceeded if it is still unreachable.
//   - Health probes that need stronger guarantees can call
//     ConnectionManager.Warm to walk the registered services.
package manager

import (
	"errors"
	"fmt"
	"sync"

	"github.com/matfagroup/otelkit/grpckit"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	"socket-gateway-service/internal/infrastructure/config"
	"socket-gateway-service/internal/infrastructure/grpc/breaker"
	"socket-gateway-service/internal/infrastructure/grpc/interceptor"
	"socket-gateway-service/internal/infrastructure/grpc/method"
	"socket-gateway-service/internal/infrastructure/grpc/resilience"
	"socket-gateway-service/internal/infrastructure/grpc/retry"
)

// ErrUnknownService is returned by Get when name was not registered.
var ErrUnknownService = errors.New("grpc manager: unknown service")

// entry holds a service's static config plus its lazily-materialised
// connection.
type entry struct {
	cfg  config.GRPCServiceConfig
	conn *grpc.ClientConn
}

// ConnectionManager is the centralised gRPC connection registry.
// Safe for concurrent use.
type ConnectionManager struct {
	mu       sync.Mutex
	services map[string]*entry
	metrics  resilience.Metrics
	closed   bool
}

// New constructs a manager with every known service pre-registered from
// cfg. Each ClientConn is created on first Get; Close shuts them all
// down. Adding a new service: extend GRPCConfig, register it here, and
// add a service-name constant.
//
// metrics is the sink for the retry + circuit-breaker interceptors
// applied to every connection; pass resilience.NoopMetrics{} to disable
// (nil is tolerated and treated as Noop).
func New(cfg config.GRPCConfig, metrics resilience.Metrics) (*ConnectionManager, func(), error) {
	if metrics == nil {
		metrics = resilience.NoopMetrics{}
	}
	m := &ConnectionManager{services: make(map[string]*entry), metrics: metrics}
	m.services[UserPresence] = &entry{cfg: cfg.UserPresence}
	m.services[UserAccount] = &entry{cfg: cfg.UserAccount}
	m.services[Media] = &entry{cfg: cfg.Media}
	m.services[UserDeviceCache] = &entry{cfg: cfg.UserDeviceCache}
	m.services[DeviceEventStore] = &entry{cfg: cfg.DeviceEventStore}
	m.services[MessageState] = &entry{cfg: cfg.MessageState}
	m.services[Group] = &entry{cfg: cfg.Group}
	return m, func() { _ = m.Close() }, nil
}

// Register adds (or replaces) a service binding. Useful in tests or for
// services whose config does not yet live on the typed GRPCConfig.
func (m *ConnectionManager) Register(name string, cfg config.GRPCServiceConfig) error {
	if name == "" {
		return errors.New("grpc manager: empty service name")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return errors.New("grpc manager: closed")
	}
	if existing, ok := m.services[name]; ok && existing.conn != nil {
		_ = existing.conn.Close()
	}
	m.services[name] = &entry{cfg: cfg}
	return nil
}

// Get returns the (possibly newly-dialled) ClientConn for name. Calls
// from many goroutines hit the fast path (RLock-style) once the
// connection exists; first-time dial holds the entry's mutex briefly.
func (m *ConnectionManager) Get(name string) (*grpc.ClientConn, error) {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, errors.New("grpc manager: closed")
	}
	e, ok := m.services[name]
	if !ok {
		m.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrUnknownService, name)
	}
	if e.conn != nil {
		conn := e.conn
		m.mu.Unlock()
		return conn, nil
	}
	conn, err := m.dial(name, e.cfg)
	if err != nil {
		m.mu.Unlock()
		return nil, err
	}
	e.conn = conn
	m.mu.Unlock()
	return conn, nil
}

// Warm dials every registered service eagerly. Optional — Get does the
// same work on demand. Call from main when you want startup to surface
// dial-time configuration errors immediately.
func (m *ConnectionManager) Warm() error {
	m.mu.Lock()
	names := make([]string, 0, len(m.services))
	for name := range m.services {
		names = append(names, name)
	}
	m.mu.Unlock()
	for _, name := range names {
		if _, err := m.Get(name); err != nil {
			return err
		}
	}
	return nil
}

// Close tears down every connection. Safe to call multiple times.
func (m *ConnectionManager) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	conns := make([]*grpc.ClientConn, 0, len(m.services))
	for _, e := range m.services {
		if e.conn != nil {
			conns = append(conns, e.conn)
			e.conn = nil
		}
	}
	m.mu.Unlock()

	var firstErr error
	for _, c := range conns {
		if err := c.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if firstErr != nil {
		return fmt.Errorf("grpc manager: close: %w", firstErr)
	}
	return nil
}

// dial assembles dial options from the per-service config and creates
// the ClientConn. Keepalive settings and the resilience + x-api-key
// interceptor chain are applied unconditionally; transport credentials
// are config-driven.
//
// RESILIENCE CHAIN (production-critical ordering):
//
//	grpc.WithChainUnaryInterceptor(breaker, retry, apiKey)
//
// The first listed interceptor is the OUTERMOST wrapper, so execution
// nests breaker( retry( apiKey( invoker ) ) ):
//   - breaker outermost: an open breaker short-circuits BEFORE retry
//     burns attempts, and it observes exactly one outcome per logical
//     call (the final result of the retried operation) — a transient
//     blip absorbed by retry never counts against the breaker;
//   - retry middle: backoff + jitter wrap only the real RPC path;
//   - apiKey innermost: the x-api-key header is injected on every
//     attempt.
//
// Both interceptors are per-connection instances (one breaker per
// service == per-dependency isolation) built from the resolved
// per-service Retry/Breaker config. Retries operate WITHIN the caller's
// per-call deadline budget (each client's withTimeout helper applies the
// per-service Timeout when no caller deadline is set).
//
// KEEPALIVE (production-critical): PermitWithoutStream is taken from
// per-service config — DO NOT hardcode it back to true. The default
// gRPC server EnforcementPolicy is MinTime=5min and rejects pings on
// idle connections with GOAWAY ENHANCE_YOUR_CALM ("too_many_pings");
// a hardcoded true here combined with any KEEPALIVE_TIME < 5min on
// such a server causes every connection to be torn down repeatedly.
// The production-safe default in env (false) only pings while there
// are active streams, which servers permit.
func (m *ConnectionManager) dial(name string, cfg config.GRPCServiceConfig) (*grpc.ClientConn, error) {
	breakerIC := breaker.New(name, toBreakerConfig(cfg.Breaker), m.metrics)
	retryIC := retry.New(toRetryPolicy(cfg.Retry), method.IsIdempotent, name, m.metrics)
	apiKeyIC := interceptor.APIKey(cfg.APIKey)

	opts := []grpc.DialOption{
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                cfg.KeepaliveTime,
			Timeout:             cfg.KeepaliveTimeout,
			PermitWithoutStream: cfg.KeepalivePermitWithoutStream,
		}),
		grpc.WithChainUnaryInterceptor(breakerIC, retryIC, apiKeyIC),
		grpckit.DialOption(),
		grpc.WithUserAgent("matfa-gateway/" + name),
	}

	if cfg.Insecure {
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else {
		// TLS hook-point. Phase 5 keeps this minimal — production deployments
		// will pass credentials.NewTLS(tlsCfg) here once the secrets layer
		// is ready.
		return nil, fmt.Errorf("grpc manager: %s: TLS dialing not implemented yet", name)
	}

	// grpc.NewClient is non-blocking; the resolver / load-balancer warms up
	// asynchronously. We do not pass a connect timeout here: the per-call
	// deadline applied by the client wrappers already bounds RPCs.
	conn, err := grpc.NewClient(cfg.Address(), opts...)
	if err != nil {
		return nil, fmt.Errorf("grpc manager: dial %s @ %s: %w", name, cfg.Address(), err)
	}
	return conn, nil
}
