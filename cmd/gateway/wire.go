//go:build wireinject

package main

import (
	"context"

	"github.com/google/wire"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/application/service"
	cacheredis "github.com/matfa/api-gateway-websocket/internal/infrastructure/cache/redis"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/messaging/kafka"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/persistence/postgres"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/websocket/adapter"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/websocket/auth"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/websocket/codec"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/websocket/registry"
	"github.com/matfa/api-gateway-websocket/internal/interfaces/ws"
)

// configSet provides the root Config and pulls each sub-config out so that
// individual adapters can depend on just what they need (DIP).
var configSet = wire.NewSet(
	config.Load,
	config.AppCfg,
	config.PostgresCfg,
	config.RedisCfg,
	config.KafkaCfg,
	config.WebSocketCfg,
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

// gatewaySet wires the Phase 2 WebSocket gateway: registries, codec,
// authenticator, Pub/Sub, adapter, application service, and HTTP server.
var gatewaySet = wire.NewSet(
	provideConnectionRegistry,
	wire.Bind(new(port.ConnectionRegistry), new(*registry.ConnectionRegistry)),

	provideEventRegistry,
	wire.Bind(new(port.EventRegistry), new(*registry.EventRegistry)),

	codec.NewJSONCodec,
	wire.Bind(new(port.Codec), new(*codec.JSONCodec)),

	auth.NewStubAuthenticator,
	wire.Bind(new(port.Authenticator), new(*auth.StubAuthenticator)),

	providePubSub,
	wire.Bind(new(port.PubSub), new(*cacheredis.PubSub)),

	adapter.NewRedisAdapter,
	wire.Bind(new(port.Adapter), new(*adapter.RedisAdapter)),

	service.NewGatewayService,
	service.NewConnectionLifecycle,

	provideLifecycleHooks,
	ws.NewServer,
)

// appSet wires the binary's composition-root struct from its dependencies.
var appSet = wire.NewSet(wire.Struct(new(app), "*"))

// initializeApp is the Wire injector. The generated implementation lives
// in wire_gen.go.
func initializeApp(ctx context.Context) (*app, func(), error) {
	wire.Build(configSet, infraSet, gatewaySet, appSet)
	return nil, nil, nil
}
