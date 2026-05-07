//go:build wireinject

package main

import (
	"context"

	"github.com/google/wire"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/cache/redis"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/messaging/kafka"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/persistence/postgres"
)

// configSet provides the root Config and pulls each sub-config out so that
// individual adapters can depend on just what they need (DIP).
var configSet = wire.NewSet(
	config.Load,
	config.AppCfg,
	config.PostgresCfg,
	config.RedisCfg,
	config.KafkaCfg,
)

// infraSet provides every adapter and binds it to its application port.
var infraSet = wire.NewSet(
	postgres.New,
	wire.Bind(new(port.Database), new(*postgres.Pool)),

	redis.New,
	wire.Bind(new(port.Cache), new(*redis.Client)),

	kafka.NewProducer,
	wire.Bind(new(port.EventPublisher), new(*kafka.Producer)),

	kafka.NewConsumer,
	wire.Bind(new(port.EventConsumer), new(*kafka.Consumer)),
)

// appSet wires the binary's composition-root struct from its dependencies.
// The "*" tag tells Wire to populate every exported field.
var appSet = wire.NewSet(wire.Struct(new(app), "*"))

// initializeApp is the Wire injector. The generated implementation lives in
// wire_gen.go.
func initializeApp(ctx context.Context) (*app, func(), error) {
	wire.Build(configSet, infraSet, appSet)
	return nil, nil, nil
}
