package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
)

// app holds the long-lived dependencies of the gateway. It is the binary's
// composition root — kept inside cmd/gateway so the application layer stays
// pure (it only owns ports). All fields are populated by Wire.
type app struct {
	Cfg       *config.Config
	DB        port.Database
	Cache     port.Cache
	Publisher port.EventPublisher
	Consumer  port.EventConsumer
}

// healthCheckAll runs every dependency's health check serially and returns
// the aggregated error. Serial execution keeps boot deterministic and avoids
// piling load on a sick dependency.
func (a *app) healthCheckAll(ctx context.Context) error {
	checks := []struct {
		name string
		fn   func(context.Context) error
	}{
		{"postgres", a.DB.HealthCheck},
		{"redis", a.Cache.HealthCheck},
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

// runUntilDone blocks until ctx is cancelled. Phase 1 has no servers to
// start; this method exists so main has a single, clear lifecycle hook.
func (a *app) runUntilDone(ctx context.Context) error {
	<-ctx.Done()
	return nil
}

// shutdown closes adapters in reverse dependency order: consumers and
// publishers first (they produce traffic), then stateful stores. Close
// methods are idempotent so a deferred Wire-cleanup running after this
// is a no-op.
func (a *app) shutdown() error {
	var errs []error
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
