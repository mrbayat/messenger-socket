package main

import (
	"github.com/matfa/api-gateway-websocket/internal/application/service"
	cacheredis "github.com/matfa/api-gateway-websocket/internal/infrastructure/cache/redis"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/websocket/registry"
	"github.com/matfa/api-gateway-websocket/internal/interfaces/ws"
)

// provideConnectionRegistry pulls the shard count out of WebSocketConfig
// so the registry constructor can keep its primitive int signature.
func provideConnectionRegistry(cfg config.WebSocketConfig) *registry.ConnectionRegistry {
	return registry.NewConnectionRegistry(cfg.RegistryShards)
}

// provideEventRegistry exists so the no-arg constructor can participate
// in a Wire provider set alongside the others.
func provideEventRegistry() *registry.EventRegistry {
	return registry.NewEventRegistry()
}

// providePubSub bridges the redis Client wrapper and the WebSocketConfig
// buffer size into the underlying go-redis client constructor.
func providePubSub(client *cacheredis.Client, cfg config.WebSocketConfig) (*cacheredis.PubSub, func(), error) {
	return cacheredis.NewPubSub(client.Inner(), cfg.AdapterPubSubBuffer)
}

// provideLifecycleHooks lifts the three callbacks off ConnectionLifecycle
// into the struct shape the WS transport expects.
func provideLifecycleHooks(lc *service.ConnectionLifecycle) ws.LifecycleHooks {
	return ws.LifecycleHooks{
		OnConnect:    lc.OnConnect,
		OnDisconnect: lc.OnDisconnect,
		OnFrame:      lc.OnFrame,
	}
}
