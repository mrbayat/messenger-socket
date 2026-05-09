package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	accountsvc "github.com/matfa/api-gateway-websocket/internal/application/service/account"
	activechatsessionsvc "github.com/matfa/api-gateway-websocket/internal/application/service/activechatsession"
	chatunreadsvc "github.com/matfa/api-gateway-websocket/internal/application/service/chatunread"
	privacypolicysvc "github.com/matfa/api-gateway-websocket/internal/application/service/privacypolicy"
	userblocksvc "github.com/matfa/api-gateway-websocket/internal/application/service/userblock"
	usercontactsvc "github.com/matfa/api-gateway-websocket/internal/application/service/usercontact"
	userpresencesvc "github.com/matfa/api-gateway-websocket/internal/application/service/userpresence"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/async"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
	grpcmanager "github.com/matfa/api-gateway-websocket/internal/infrastructure/grpc/manager"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/socketio"
	socketioadapter "github.com/matfa/api-gateway-websocket/internal/infrastructure/socketio/adapter"
	socketiohandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler"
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

	AsyncRunner *async.Runner

	AccountService           accountsvc.UserAccountService
	ActiveChatSessionService activechatsessionsvc.ActiveChatSessionService
	ChatUnreadService        chatunreadsvc.ChatUnreadService
	UserBlockService         userblocksvc.UserBlockService
	UserPresenceService      userpresencesvc.UserPresenceService
	UserContactService       usercontactsvc.UserContactService
	PrivacyPolicyService     privacypolicysvc.PrivacyPolicyService

	Registrars []socketiohandler.Registrar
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

func (a *app) runUntilDone(ctx context.Context) error {
	return a.SocketIO.Start(ctx)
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
	if err := a.Cache.Close(); err != nil {
		errs = append(errs, fmt.Errorf("redis: %w", err))
	}
	a.DB.Close()
	return errors.Join(errs...)
}

func (a *app) registerHandlers() {
	socketiohandler.Install(a.SocketIO.IO(), a.Registrars)
}
