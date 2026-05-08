package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/socketio"
	socketioadapter "github.com/matfa/api-gateway-websocket/internal/infrastructure/socketio/adapter"
	socketiohandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler"
)

// app holds the long-lived dependencies of the gateway. It is the
// binary's composition root — kept inside cmd/gateway so the application
// layer stays pure (it only owns ports and use cases). Populated by Wire.
type app struct {
	Cfg       *config.Config
	DB        port.Database
	Cache     port.Cache
	Publisher port.EventPublisher
	Consumer  port.EventConsumer

	SocketIO        *socketio.Server
	SocketIOAdapter *socketioadapter.RedisAdapter
	Emitter         port.Emitter

	Registrars []socketiohandler.Registrar
}

// healthCheckAll runs every dependency's health check serially and
// returns the aggregated error. Serial execution keeps the boot
// deterministic and avoids piling load on a sick dependency.
func (a *app) healthCheckAll(ctx context.Context) error {
	checks := []struct {
		name string
		fn   func(context.Context) error
	}{
		{"postgres", a.DB.HealthCheck},
		{"redis", a.Cache.HealthCheck},
		{"socketio-redis-adapter", a.SocketIOAdapter.HealthCheck},
		{"kafka-producer", a.Publisher.HealthCheck},
		{"kafka-consumer", a.Consumer.HealthCheck},
	}

	var errs []error
	for _, c := range checks {
		if err := c.fn(ctx); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", c.name, err))
		}
	}
	return errors.Join(errs...)
}

// runUntilDone starts the Socket.IO server and blocks until ctx is
// cancelled. Other Phase 1 services (Postgres, Redis, Kafka) are passive
// dependencies; the only foreground process is the HTTP listener.
func (a *app) runUntilDone(ctx context.Context) error {
	return a.SocketIO.Start(ctx)
}

// shutdown closes resources in reverse dependency order: stop accepting
// connections first, then drain back-end services. Close methods are
// idempotent so the deferred Wire-cleanup running afterwards is a no-op.
func (a *app) shutdown() error {
	var errs []error
	if err := a.SocketIO.Close(); err != nil {
		errs = append(errs, fmt.Errorf("socketio-server: %w", err))
	}
	if err := a.SocketIOAdapter.Close(); err != nil {
		errs = append(errs, fmt.Errorf("socketio-adapter: %w", err))
	}
	if err := a.Consumer.Close(); err != nil {
		errs = append(errs, fmt.Errorf("kafka-consumer: %w", err))
	}
	if err := a.Publisher.Close(); err != nil {
		errs = append(errs, fmt.Errorf("kafka-producer: %w", err))
	}
	if err := a.Cache.Close(); err != nil {
		errs = append(errs, fmt.Errorf("redis: %w", err))
	}
	a.DB.Close()
	return errors.Join(errs...)
}

// registerHandlers installs every event handler on the default Socket.IO
// namespace. Called once after Wire builds the graph and before the HTTP
// server starts accepting connections.
func (a *app) registerHandlers() {
	socketiohandler.Install(a.SocketIO.IO(), a.Registrars)
}
