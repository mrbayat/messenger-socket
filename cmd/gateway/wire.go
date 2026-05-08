//go:build wireinject

package main

import (
	"context"

	"github.com/google/wire"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/application/usecase/heartbeat"
	cacheredis "github.com/matfa/api-gateway-websocket/internal/infrastructure/cache/redis"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
	userpresenceclient "github.com/matfa/api-gateway-websocket/internal/infrastructure/grpc/client/user_presence"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/grpc/manager"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/messaging/kafka"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/persistence/postgres"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/socketio"
	socketioadapter "github.com/matfa/api-gateway-websocket/internal/infrastructure/socketio/adapter"
	socketiohandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler"
)

// configSet provides the root Config and pulls each sub-config out so
// individual adapters depend on just what they need (DIP).
var configSet = wire.NewSet(
	config.Load,
	config.AppCfg,
	config.PostgresCfg,
	config.RedisCfg,
	config.KafkaCfg,
	config.SocketIOCfg,
	config.GRPCCfg,
)

// infraSet wires the Phase 1 adapters and binds them to their ports.
var infraSet = wire.NewSet(
	postgres.New,
	wire.Bind(new(port.Database), new(*postgres.Pool)),

	cacheredis.New,
	wire.Bind(new(port.Cache), new(*cacheredis.Client)),

	kafka.NewProducer,
	wire.Bind(new(port.EventPublisher), new(*kafka.Producer)),

	kafka.NewConsumer,
	wire.Bind(new(port.EventConsumer), new(*kafka.Consumer)),
)

// gatewaySet wires the Phase 4 Socket.IO server, its Redis adapter,
// and the Emitter port that use cases depend on.
var gatewaySet = wire.NewSet(
	socketioadapter.New,
	provideAdapterConstructor,

	socketio.NewServer,
	provideSocketIOServer,

	socketio.NewEmitter,
	wire.Bind(new(port.Emitter), new(*socketio.Emitter)),
)

// handlersSet wires every per-event handler and aggregates them into a
// []Registrar that main installs after Wire builds the graph. Adding a
// new event = one constructor here + provideRegistrars.
var handlersSet = wire.NewSet(
	heartbeat.NewUseCase,
	socketiohandler.NewHeartbeatHandler,
	provideRegistrars,
)

// grpcSet wires the gRPC connection manager and every per-service
// client adapter. Adding a new gRPC service: append its New
// constructor and the matching wire.Bind for its port. Nothing else
// in this file needs to change.
var grpcSet = wire.NewSet(
	manager.New,

	userpresenceclient.New,
	wire.Bind(new(port.UserPresenceClient), new(*userpresenceclient.Client)),
)

var appSet = wire.NewSet(wire.Struct(new(app), "*"))

func initializeApp(ctx context.Context) (*app, func(), error) {
	wire.Build(configSet, infraSet, gatewaySet, handlersSet, grpcSet, appSet)
	return nil, nil, nil
}
