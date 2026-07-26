package main

import (
	"context"
	"errors"
	"fmt"

	"golang.org/x/sync/errgroup"

	"socket-gateway-service/internal/application/port"
	ratelimitapp "socket-gateway-service/internal/application/ratelimit"
	"socket-gateway-service/internal/application/routing/dispatcher"
	accountsvc "socket-gateway-service/internal/application/service/account"
	devicechatsvc "socket-gateway-service/internal/application/service/devicechat"
	devicemessagesvc "socket-gateway-service/internal/application/service/devicemessage"
	devicesequencesvc "socket-gateway-service/internal/application/service/devicesequence"
	eventdispatchersvc "socket-gateway-service/internal/application/service/eventdispatcher"
	privacypolicysvc "socket-gateway-service/internal/application/service/privacypolicy"
	userblocksvc "socket-gateway-service/internal/application/service/userblock"
	usercontactsvc "socket-gateway-service/internal/application/service/usercontact"
	userpresencesvc "socket-gateway-service/internal/application/service/userpresence"
	"socket-gateway-service/internal/application/socketsession"
	disconnectuc "socket-gateway-service/internal/application/usecase/disconnect"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	"socket-gateway-service/internal/infrastructure/async"
	cassandrainfra "socket-gateway-service/internal/infrastructure/cassandra"
	"socket-gateway-service/internal/infrastructure/config"
	grpcmanager "socket-gateway-service/internal/infrastructure/grpc/manager"
	kafkainfra "socket-gateway-service/internal/infrastructure/messaging/kafka"
	natsinfra "socket-gateway-service/internal/infrastructure/messaging/nats"
	routingmodule "socket-gateway-service/internal/infrastructure/routing/module"
	"socket-gateway-service/internal/infrastructure/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
	ratelimitmw "socket-gateway-service/internal/interfaces/socketio/ratelimit"
)

// app holds the long-lived dependencies of the gateway. Populated by Wire.
type app struct {
	Cfg       *config.Config
	Cache     port.Cache
	Publisher port.EventPublisher
	Consumer  port.EventConsumer
	// SyncPublisher is the synchronous, publish-confirmed Kafka
	// producer used by IDENTIFY cache-bootstrap. Held on the app
	// struct so its lifecycle (HealthCheck, Close) is reachable
	// from healthCheckAll / shutdown.
	SyncPublisher *kafkainfra.SyncProducer

	// NATSClient owns the NATS connection used by port.Publisher
	// (device online / offline / heartbeat subjects) and by
	// NATSConsumerRunner (inbound SubjectHandlers such as presence.user).
	NATSClient *natsinfra.Client

	SocketIO *socketio.Server

	GRPCManager  *grpcmanager.ConnectionManager
	UserPresence port.UserPresenceClient
	UserAccount  port.UserAccountClient
	Media        port.MediaClient

	Cassandra *cassandrainfra.Client

	// Phase 1 device-event substrate. The dispatcher is the SOLE
	// entry point for the new device:event channel; example services
	// are registered so Wire materializes the graph (no consumers
	// yet — future feature handlers will inject them).
	DeviceSequence  *devicesequencesvc.Service
	EventDispatcher *eventdispatchersvc.Service
	DeviceMessage   *devicemessagesvc.Service
	DeviceChat      *devicechatsvc.Service

	AsyncRunner *async.Runner

	KafkaConsumerRunner *kafkainfra.ConsumerRunner
	NATSConsumerRunner  *natsinfra.ConsumerRunner

	AccountService       accountsvc.UserAccountService
	UserBlockService     userblocksvc.UserBlockService
	UserPresenceService  userpresencesvc.UserPresenceService
	UserContactService   usercontactsvc.UserContactService
	PrivacyPolicyService privacypolicysvc.PrivacyPolicyService

	Registrars []socketiohandler.Registrar

	SocketErrors domainsocketio.SocketErrorResponder

	// Permanent socket-session primitives. Stays in the app struct
	// even after identify/ is removed — real auth uses these.
	SessionStore  socketsession.SocketSessionStore
	AuthValidator socketsession.SocketAuthValidator

	// Disconnect cleanup. Reads the session, deregisters routing,
	// fires NATS device-offline. Wired into Install so the per-socket
	// disconnect callback can invoke it before the session is
	// deleted from the store.
	DisconnectHandler disconnectuc.Handler

	// RoutingModule is the directed-routing subsystem (Phase 5). Started
	// in runUntilDone; Register/Deregister/Heartbeat drive lifecycle.
	RoutingModule *routingmodule.Module
	// Dispatcher is the cutover facade (Router + LocalSocketDispatcher)
	// for local ACK / Route(user|device) call sites.
	Dispatcher dispatcher.Dispatcher

	// RateLimit is the per-event rate limiter (application service). It
	// is attached as a socket middleware in Install; nil / disabled means
	// no middleware is installed. RLRejectOnMissingUser disconnects a
	// socket whose identity is absent instead of limiting an empty key.
	RateLimit             *ratelimitapp.Service
	RLRejectOnMissingUser bool
}

// healthCheckAll runs every dependency's health check serially. The
// gRPC manager has no boot-time health check on purpose — connections
// are lazy and the per-call timeout surfaces unreachable peers cleanly
// without blocking startup.
func (a *app) healthCheckAll(ctx context.Context) error {
	checks := []struct {
		name string
		fn   func(context.Context) error
	}{
		{"redis", a.Cache.HealthCheck},
		{"kafka-producer", a.Publisher.HealthCheck},
		{"kafka-consumer", a.Consumer.HealthCheck},
		{"kafka-sync-producer", a.SyncPublisher.HealthCheck},
		{"nats", a.NATSClient.HealthCheck},
		{"cassandra", a.Cassandra.HealthCheck},
	}

	var errs []error
	for _, c := range checks {
		if err := c.fn(ctx); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", c.name, err))
		}
	}
	return errors.Join(errs...)
}

// runUntilDone runs every long-lived component of the process under
// a single derived context and blocks until any of them returns. The
// errgroup wiring is the single point where new always-on
// subsystems (Kafka consumers, future schedulers, etc.) plug in —
// ctx cancellation from main's signal handler propagates to all of
// them simultaneously.
//
// Returning errgroup's first non-nil error preserves the exit-code
// path in main; a nil return on graceful shutdown keeps the success
// path unchanged.
func (a *app) runUntilDone(ctx context.Context) error {
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error { return a.SocketIO.Start(gctx) })
	g.Go(func() error { return a.KafkaConsumerRunner.Run(gctx) })
	g.Go(func() error { return a.NATSConsumerRunner.Run(gctx) })
	if a.RoutingModule != nil {
		// Module.Start returns after the inbox subscription is up (or
		// fails); heartbeat/dispatcher loops keep running on gctx.
		// Block until cancellation so errgroup owns the lifecycle.
		g.Go(func() error {
			if err := a.RoutingModule.Start(gctx); err != nil {
				return err
			}
			<-gctx.Done()
			return gctx.Err()
		})
	}
	return g.Wait()
}

// shutdown closes resources in reverse dependency order. Close methods
// are idempotent so the deferred Wire-cleanup running afterwards is a
// no-op.
//
// Order rationale: stop accepting WebSocket traffic first (so no new
// HEARTBEATs schedule async tasks), then drain the async runner (so
// already-scheduled tasks finish their gRPC calls), then tear down the
// gRPC connection manager (which would otherwise pull conns out from
// under any in-flight async task).
func (a *app) shutdown() error {
	var errs []error
	if err := a.SocketIO.Close(); err != nil {
		errs = append(errs, fmt.Errorf("socketio-server: %w", err))
	}
	if err := a.AsyncRunner.Close(); err != nil {
		errs = append(errs, fmt.Errorf("async-runner: %w", err))
	}
	if err := a.GRPCManager.Close(); err != nil {
		errs = append(errs, fmt.Errorf("grpc-manager: %w", err))
	}
	if err := a.Consumer.Close(); err != nil {
		errs = append(errs, fmt.Errorf("kafka-consumer: %w", err))
	}
	if err := a.Publisher.Close(); err != nil {
		errs = append(errs, fmt.Errorf("kafka-producer: %w", err))
	}
	if err := a.SyncPublisher.Close(); err != nil {
		errs = append(errs, fmt.Errorf("kafka-sync-producer: %w", err))
	}
	if err := a.NATSClient.Close(); err != nil {
		errs = append(errs, fmt.Errorf("nats: %w", err))
	}
	if err := a.Cache.Close(); err != nil {
		errs = append(errs, fmt.Errorf("redis: %w", err))
	}
	if err := a.Cassandra.Close(); err != nil {
		errs = append(errs, fmt.Errorf("cassandra: %w", err))
	}
	return errors.Join(errs...)
}

func (a *app) registerHandlers() {
	// Only attach the rate-limit middleware when the feature is enabled —
	// a disabled limiter installs nothing (zero per-event overhead).
	var rateLimiter ratelimitmw.Decider
	if a.RateLimit != nil && a.RateLimit.Enabled() {
		rateLimiter = a.RateLimit
	}
	socketiohandler.Install(
		a.SocketIO.IO(),
		a.Registrars,
		a.SocketErrors,
		a.SessionStore,
		a.AuthValidator,
		a.DisconnectHandler,
		a.RoutingModule.Register,
		a.Cfg.Routing.ConnTTL,
		rateLimiter,
		a.RLRejectOnMissingUser,
	)
}
