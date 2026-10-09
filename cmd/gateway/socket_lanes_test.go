package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/infrastructure/config"
	"socket-gateway-service/internal/interfaces/socketio/lanes"
)

func testSocketIOLanesConfig() config.SocketIOConfig {
	return config.SocketIOConfig{Lanes: config.SocketLanesConfig{
		Enabled:                true,
		QueueCapacity:          64,
		QueueCapacityOverrides: map[string]int{"default": 256},
		EventTimeout:           20 * time.Second,
	}}
}

func TestSocketLanes_EveryProductionEventHasExplicitLane(t *testing.T) {
	registrars := productionRegistrars()
	reg, err := provideRateLimitRegistry(testRateLimitConfig(), registrars)
	require.NoError(t, err)

	got, err := provideSocketLanes(testSocketIOLanesConfig(), reg, registrars)
	require.NoError(t, err)
	require.NotNil(t, got)
	for _, r := range registrars {
		_, ok := got.Table[r.Event()]
		assert.Truef(t, ok, "event %q has no explicit lane", r.Event())
	}
}

func TestSocketLanes_Assignments(t *testing.T) {
	table := socketLaneTable()
	assert.Equal(t, lanes.Chat, table.LaneFor(event.DirectMessageSend))
	assert.Equal(t, lanes.Presence, table.LaneFor(event.AppState))
	assert.Equal(t, lanes.Presence, table.LaneFor(event.ChatTypingStart))
	assert.Equal(t, lanes.Call, table.LaneFor(event.CallStart))
	assert.Equal(t, lanes.Call, table.LaneFor(event.CallLeaved))
	assert.Equal(t, lanes.Default, table.LaneFor(event.AccessTokenResume))
	assert.Equal(t, lanes.Default, table.LaneFor("unknown:event"))
}

func TestSocketLanes_ConfigMapping(t *testing.T) {
	got, err := provideSocketLanes(testSocketIOLanesConfig(), nil, nil)
	require.NoError(t, err)
	assert.Equal(t, 64, got.Config.CapacityFor(lanes.Chat))
	assert.Equal(t, 256, got.Config.CapacityFor(lanes.Default))
	assert.Equal(t, 20*time.Second, got.Config.EventTimeout)
	assert.Equal(t, lanes.AbandonReject, got.Config.AbandonLimitAction, "omitted on_abandon_limit means reject")
	assert.Equal(t, 60*time.Second, got.Config.MaxPause(), "omitted max_pause_multiplier means 3")

	cfg := testSocketIOLanesConfig()
	cfg.Lanes.OnAbandonLimit = "close"
	cfg.Lanes.MaxPauseMultiplier = 5
	got, err = provideSocketLanes(cfg, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, lanes.AbandonClose, got.Config.AbandonLimitAction)
	assert.Equal(t, 100*time.Second, got.Config.MaxPause())
}

func TestSocketLanes_UnknownAbandonLimitActionFails(t *testing.T) {
	cfg := testSocketIOLanesConfig()
	cfg.Lanes.OnAbandonLimit = "off"
	_, err := provideSocketLanes(cfg, nil, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "on_abandon_limit")
}

func TestSocketLanes_DisabledReturnsNil(t *testing.T) {
	cfg := testSocketIOLanesConfig()
	cfg.Lanes.Enabled = false
	got, err := provideSocketLanes(cfg, nil, productionRegistrars())
	require.NoError(t, err)
	assert.Nil(t, got)
}

func TestSocketLanes_FailsStartupForEventWithoutLane(t *testing.T) {
	registrars := append(productionRegistrars(), unlimitedRegistrar{event: "new:unlaned:event"})
	got, err := provideSocketLanes(testSocketIOLanesConfig(), nil, registrars)
	require.Error(t, err)
	assert.Nil(t, got)
	assert.Contains(t, err.Error(), "new:unlaned:event")
}

func TestSocketLanes_UnknownOverrideLaneFails(t *testing.T) {
	cfg := testSocketIOLanesConfig()
	cfg.Lanes.QueueCapacityOverrides = map[string]int{"chats": 10}
	_, err := provideSocketLanes(cfg, nil, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "chats")
}
