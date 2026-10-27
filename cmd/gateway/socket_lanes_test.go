package main

import (
	"context"
	"log/slog"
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
		QueueCapacity:          100,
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
	assert.Equal(t, lanes.Chat, table.LaneFor(event.EditDirectMessage))
	assert.Equal(t, lanes.Chat, table.LaneFor(event.ChatJoin))
	assert.Equal(t, lanes.Chat, table.LaneFor(event.ChatLeave))
	assert.Equal(t, lanes.ChatDelete, table.LaneFor(event.DirectMessageClearSync))
	assert.Equal(t, lanes.ChatDelete, table.LaneFor(event.DirectMessageDeleteForMeSync))
	assert.Equal(t, lanes.ChatDelete, table.LaneFor(event.DirectMessageDeleteForEveryoneSync))
	assert.Equal(t, lanes.ChatDelete, table.LaneFor(event.DirectMessageDeleteChatSync))
	assert.Equal(t, lanes.ChatPin, table.LaneFor(event.PinChatMessage))
	assert.Equal(t, lanes.ChatPin, table.LaneFor(event.UnpinChatMessage))
	assert.Equal(t, lanes.ChatPin, table.LaneFor(event.LockChat))
	assert.Equal(t, lanes.ChatPin, table.LaneFor(event.UnlockChat))
	assert.Equal(t, lanes.ChatPin, table.LaneFor(event.PinChatSync))
	assert.Equal(t, lanes.ChatPin, table.LaneFor(event.ArchiveChatSync))
	assert.Equal(t, lanes.ChatPin, table.LaneFor(event.ChatFolderSync))
	assert.Equal(t, lanes.ChatPin, table.LaneFor(event.ChatLockState))
	assert.Equal(t, lanes.Presence, table.LaneFor(event.AppState))
	assert.Equal(t, lanes.Presence, table.LaneFor(event.ChatTypingStart))
	assert.Equal(t, lanes.Call, table.LaneFor(event.CallStart))
	assert.Equal(t, lanes.Call, table.LaneFor(event.CallLeaved))
	assert.Equal(t, lanes.Default, table.LaneFor(event.AccessTokenResume))
	assert.Equal(t, lanes.Default, table.LaneFor("unknown:event"))
}

func TestSocketLanes_ReceiptLaneHoldsOnlyDirectChatReceipts(t *testing.T) {
	receipts := map[string]bool{event.DirectMessageDeliveredAck: true, event.DirectMessageSeenAck: true}
	for ev, l := range socketLaneTable() {
		if receipts[ev] {
			assert.Equalf(t, lanes.Receipt, l, "%s must be in the receipt lane", ev)
		} else {
			assert.NotEqualf(t, lanes.Receipt, l, "%s must not be in the receipt lane", ev)
		}
	}
	for ev := range receipts {
		_, ok := socketLaneTable()[ev]
		assert.Truef(t, ok, "%s is mapped explicitly", ev)
	}
}

func TestSocketLanes_BurstCheckLogsNoWarning(t *testing.T) {
	var warnings []string
	prev := slog.Default()
	slog.SetDefault(slog.New(recordWarnings{&warnings}))
	t.Cleanup(func() { slog.SetDefault(prev) })

	registrars := productionRegistrars()
	reg, err := provideRateLimitRegistry(testRateLimitConfig(), registrars)
	require.NoError(t, err)
	got, err := provideSocketLanes(testSocketIOLanesConfig(), reg, registrars)
	require.NoError(t, err)
	assert.Empty(t, warnings)
	assert.Equal(t, 100, got.Config.CapacityFor(lanes.Receipt))

	small := testSocketIOLanesConfig()
	small.Lanes.QueueCapacityOverrides = map[string]int{"default": 256, "receipt": 8}
	_, err = provideSocketLanes(small, reg, registrars)
	require.NoError(t, err)
	assert.Equal(t, []string{"socket lane smaller than rate-limit burst", "socket lane smaller than rate-limit burst"}, warnings,
		"one warning per receipt event when the lane is below the signal burst of 30")
}

type recordWarnings struct{ msgs *[]string }

func (recordWarnings) Enabled(_ context.Context, l slog.Level) bool { return l >= slog.LevelWarn }
func (r recordWarnings) Handle(_ context.Context, rec slog.Record) error {
	*r.msgs = append(*r.msgs, rec.Message)
	return nil
}
func (r recordWarnings) WithAttrs([]slog.Attr) slog.Handler { return r }
func (r recordWarnings) WithGroup(string) slog.Handler      { return r }

func TestSocketLanes_ConfigMapping(t *testing.T) {
	got, err := provideSocketLanes(testSocketIOLanesConfig(), nil, nil)
	require.NoError(t, err)
	assert.Equal(t, 100, got.Config.CapacityFor(lanes.Chat))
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
