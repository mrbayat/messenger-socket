package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/application/service"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
	"github.com/matfa/api-gateway-websocket/internal/interfaces/ws"
)

// app holds the long-lived dependencies of the gateway. It is the binary's
// composition root — kept inside cmd/gateway so the application layer stays
// pure (it only owns ports and services). All fields are populated by Wire.
type app struct {
	Cfg       *config.Config
	DB        port.Database
	Cache     port.Cache
	Publisher port.EventPublisher
	Consumer  port.EventConsumer

	PubSub  port.PubSub
	Adapter port.Adapter
	Gateway *service.GatewayService
	WS      *ws.Server
}

// healthCheckAll runs every dependency's health check serially and returns
// the aggregated error. Serial execution keeps boot deterministic and
// avoids piling load on a sick dependency.
func (a *app) healthCheckAll(ctx context.Context) error {
	checks := []struct {
		name string
		fn   func(context.Context) error
	}{
		{"postgres", a.DB.HealthCheck},
		{"redis", a.Cache.HealthCheck},
		{"redis-pubsub", a.PubSub.HealthCheck},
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

// runUntilDone starts the cross-instance adapter and the WebSocket server,
// then blocks until ctx is cancelled (SIGINT/SIGTERM in main). The Adapter
// loop runs in its own goroutine; the WS server's Start blocks here.
func (a *app) runUntilDone(ctx context.Context) error {
	if err := a.Adapter.Start(ctx); err != nil {
		return fmt.Errorf("adapter start: %w", err)
	}
	return a.WS.Start(ctx)
}

// shutdown closes adapters in reverse dependency order. Close methods are
// idempotent so the deferred Wire-cleanup running afterwards is a no-op.
func (a *app) shutdown() error {
	var errs []error
	if err := a.WS.Close(); err != nil {
		errs = append(errs, fmt.Errorf("ws-server: %w", err))
	}
	if err := a.Adapter.Close(); err != nil {
		errs = append(errs, fmt.Errorf("adapter: %w", err))
	}
	if err := a.PubSub.Close(); err != nil {
		errs = append(errs, fmt.Errorf("redis-pubsub: %w", err))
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
