package main

import (
	"context"
	"errors"
	"fmt"

	"golang.org/x/sync/errgroup"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	accountsvc "github.com/matfa/api-gateway-websocket/internal/application/service/account"
	activechatsessionsvc "github.com/matfa/api-gateway-websocket/internal/application/service/activechatsession"
	chatunreadsvc "github.com/matfa/api-gateway-websocket/internal/application/service/chatunread"
	outboxprocessorsvc "github.com/matfa/api-gateway-websocket/internal/application/service/outboxprocessor"
	privacypolicysvc "github.com/matfa/api-gateway-websocket/internal/application/service/privacypolicy"
	userblocksvc "github.com/matfa/api-gateway-websocket/internal/application/service/userblock"
	usercontactsvc "github.com/matfa/api-gateway-websocket/internal/application/service/usercontact"
	usergroupssvc "github.com/matfa/api-gateway-websocket/internal/application/service/usergroups"
	userpresencesvc "github.com/matfa/api-gateway-websocket/internal/application/service/userpresence"
	"github.com/matfa/api-gateway-websocket/internal/application/socketsession"
	domainsocketio "github.com/matfa/api-gateway-websocket/internal/domain/socketio"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/async"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
	grpcmanager "github.com/matfa/api-gateway-websocket/internal/infrastructure/grpc/manager"
	kafkainfra "github.com/matfa/api-gateway-websocket/internal/infrastructure/messaging/kafka"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/socketio"
	socketioadapter "github.com/matfa/api-gateway-websocket/internal/infrastructure/socketio/adapter"
	socketiohandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler"
	// TODO(cleanup): temporary IDENTIFY handler — remove with the identify package.
	identifyhandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/identify"
)

// app holds the long-lived dependencies of the gateway. Populated by Wire.
type app struct {
	Cfg       *config.Config
	DB        port.Database
	Cache     port.Cache
	Publisher port.EventPublisher
	Consumer  port.EventConsumer

	SocketIO        *socketio.Server
	SocketIOAdapter *socketioadapter.RedisAdapter
	Emitter         port.Emitter

	GRPCManager  *grpcmanager.ConnectionManager
	UserPresence port.UserPresenceClient
	UserAccount  port.UserAccountClient
	UserGroups   port.UserGroupsClient

	AsyncRunner *async.Runner

	KafkaConsumerRunner *kafkainfra.ConsumerRunner

	OutboxProcessor *outboxprocessorsvc.Processor
	OutboxPublisher *kafkainfra.SyncProducer

	AccountService           accountsvc.UserAccountService
	ActiveChatSessionService activechatsessionsvc.ActiveChatSessionService
	ChatUnreadService        chatunreadsvc.ChatUnreadService
	UserBlockService         userblocksvc.UserBlockService
	UserPresenceService      userpresencesvc.UserPresenceService
	UserContactService       usercontactsvc.UserContactService
	UserGroupsService        usergroupssvc.UserGroupsService
	PrivacyPolicyService     privacypolicysvc.PrivacyPolicyService

	Registrars []socketiohandler.Registrar

	SocketErrors domainsocketio.SocketErrorResponder

	// Permanent socket-session primitives. Stays in the app struct
	// even after identify/ is removed — real auth uses these.
	SessionStore socketsession.SocketSessionStore

	// TODO(cleanup): temporary IDENTIFY handler — remove with the
	// identify package. SessionStore (above) stays.
	IdentifyHandler *identifyhandler.Handler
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
	g.Go(func() error { return a.OutboxProcessor.Run(gctx) })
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
	if err := a.SocketIOAdapter.Close(); err != nil {
		errs = append(errs, fmt.Errorf("socketio-adapter: %w", err))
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
	if err := a.OutboxPublisher.Close(); err != nil {
		errs = append(errs, fmt.Errorf("kafka-outbox-producer: %w", err))
	}
	if err := a.Cache.Close(); err != nil {
		errs = append(errs, fmt.Errorf("redis: %w", err))
	}
	a.DB.Close()
	return errors.Join(errs...)
}

func (a *app) registerHandlers() {
	socketiohandler.Install(
		a.SocketIO.IO(),
		a.Registrars,
		a.SocketErrors,
		a.SessionStore,
		a.IdentifyHandler,
	)
}
