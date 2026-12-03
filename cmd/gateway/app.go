package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"
	"golang.org/x/sync/errgroup"

	"socket-gateway-service/internal/application/port"
	ratelimitapp "socket-gateway-service/internal/application/ratelimit"
	"socket-gateway-service/internal/application/routing/dispatcher"
	accountsvc "socket-gateway-service/internal/application/service/account"
	eventdispatchersvc "socket-gateway-service/internal/application/service/eventdispatcher"
	groupinfosvc "socket-gateway-service/internal/application/service/groupinfo"
	privacypolicysvc "socket-gateway-service/internal/application/service/privacypolicy"
	userblocksvc "socket-gateway-service/internal/application/service/userblock"
	usercontactsvc "socket-gateway-service/internal/application/service/usercontact"
	userpresencesvc "socket-gateway-service/internal/application/service/userpresence"
	"socket-gateway-service/internal/application/socketsession"
	disconnectuc "socket-gateway-service/internal/application/usecase/disconnect"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	"socket-gateway-service/internal/infrastructure/async"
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
	// producer used by IDENTIFY cache-bootstrap and the notification
	// buffer. Held on the app struct so its lifecycle (HealthCheck,
	// Close) is reachable from healthCheckAll / shutdown.
	SyncPublisher *kafkainfra.SyncProducer

	// NotificationBuffer batches send-notification Kafka publishes.
	// Stopped after async-runner drain and before SyncProducer Close.
	NotificationBuffer *kafkainfra.NotificationBuffer

	// NATSClient owns the NATS connection used by port.Publisher
	// (device online / offline / heartbeat subjects) and by
	// NATSConsumerRunner (inbound SubjectHandlers such as presence.user
	// and media.events.>).
	NATSClient *natsinfra.Client

	SocketIO *socketio.Server

	GRPCManager  *grpcmanager.ConnectionManager
	UserPresence   port.UserPresenceClient
	UserAccount    port.UserAccountClient
	Media          port.MediaClient
	Group          port.GroupInternalClient
	GroupMessaging port.GroupMessagingClient
	DeviceSync     port.DeviceSyncClient

	// Phase 1 device-event substrate. The dispatcher is the SOLE
	// entry point for the new device:event channel.
	EventDispatcher *eventdispatchersvc.Service

	AsyncRunner *async.Runner

	KafkaConsumerRunner *kafkainfra.ConsumerRunner
	NATSConsumerRunner  *natsinfra.ConsumerRunner

	AccountService       accountsvc.UserAccountService
	UserBlockService     userblocksvc.UserBlockService
	UserPresenceService  userpresencesvc.UserPresenceService
	UserContactService   usercontactsvc.UserContactService
	GroupInfoService     groupinfosvc.GroupInfoService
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

	// SocketLanes runs each socket's inbound events through ordered
	// per-socket lanes; nil (socketio.lanes.enabled=false) keeps the
	// library's original unordered dispatch.
	SocketLanes *socketiohandler.Lanes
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
	components := []func(context.Context) error{
		a.SocketIO.Start,
		a.KafkaConsumerRunner.Run,
		a.NATSConsumerRunner.Run,
	}
	if a.RoutingModule != nil {
		// Module.Start returns after the inbox subscription is up (or
		// fails); heartbeat/dispatcher loops keep running on ctx.
		components = append(components, blockAfterStart(a.RoutingModule.Start))
	}
	return runComponents(ctx, components...)
}

// runComponents runs every component under one errgroup and returns
// the first real error. context.Canceled after the parent ctx was
// cancelled (SIGINT/SIGTERM) is a graceful shutdown and returns nil, so
// main runs the shutdown sequence and exits 0.
func runComponents(ctx context.Context, components ...func(context.Context) error) error {
	g, gctx := errgroup.WithContext(ctx)
	for _, run := range components {
		g.Go(func() error { return run(gctx) })
	}
	err := g.Wait()
	if err != nil && errors.Is(err, context.Canceled) && ctx.Err() != nil {
		return nil
	}
	return err
}

// blockAfterStart adapts a Start that returns once its background loops
// are up into a component that blocks until ctx is cancelled, so the
// errgroup owns its lifecycle. Cancellation is a clean exit (nil).
func blockAfterStart(start func(context.Context) error) func(context.Context) error {
	return func(ctx context.Context) error {
		if err := start(ctx); err != nil {
			return err
		}
		<-ctx.Done()
		return nil
	}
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
	slog.Info("gateway shutting down", logkit.Component("main"))
	var errs []error
	closeStep := func(name string, fn func() error) {
		if err := fn(); err != nil {
			slog.Warn("shutdown step failed",
				slog.String("step", name),
				slog.String("error", err.Error()),
				logkit.Component("main"),
			)
			errs = append(errs, fmt.Errorf("%s: %w", name, err))
		}
	}
	closeStep("socketio-server", a.SocketIO.Close)
	closeStep("async-runner", a.AsyncRunner.Close)
	closeStep("notification-buffer", a.NotificationBuffer.Stop)
	closeStep("grpc-manager", a.GRPCManager.Close)
	closeStep("kafka-consumer", a.Consumer.Close)
	closeStep("kafka-producer", a.Publisher.Close)
	closeStep("kafka-sync-producer", a.SyncPublisher.Close)
	closeStep("nats", a.NATSClient.Close)
	closeStep("redis", a.Cache.Close)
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
		a.SocketLanes,
	)
}
