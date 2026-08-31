package mediaevent_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/messaging/mediaevent"
	"socket-gateway-service/internal/domain/call"
)

const testSubjectWildcard = "media.events.>"

const (
	testRoomID   = "room-123"
	testDeviceID = "device-poor"
)

func newHandler(quality *stubQuality) *mediaevent.Handler {
	if quality == nil {
		quality = &stubQuality{}
	}
	return mediaevent.NewHandler(testSubjectWildcard, quality)
}

func captureLogs(t *testing.T) *logBuffer {
	t.Helper()
	buf := &logBuffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func peerJoinedJSON() []byte {
	raw, _ := json.Marshal(map[string]any{
		"type":      "peer.joined",
		"timestamp": "2026-08-11T10:00:00.000Z",
		"roomId":    "room-123",
		"deviceId":  "device-456",
		"payload": map[string]any{
			"roomId":            "room-123",
			"deviceId":          "device-456",
			"existingPeerCount": 1,
		},
	})
	return raw
}

func qualityJSON(eventType, roomID, deviceID string) []byte {
	raw, _ := json.Marshal(map[string]any{
		"type":      eventType,
		"timestamp": "2026-08-31T10:00:00.000Z",
		"roomId":    roomID,
		"deviceId":  deviceID,
		"payload":   map[string]any{"kind": "video"},
	})
	return raw
}

func TestHandler_Subject_IsWildcard(t *testing.T) {
	assert.Equal(t, testSubjectWildcard, newHandler(nil).Subject())
}

func TestHandler_Handle_ValidPeerJoined_LogsEvent(t *testing.T) {
	logs := captureLogs(t)
	quality := &stubQuality{}
	h := newHandler(quality)

	err := h.Handle(context.Background(), "media.events.peer.joined", peerJoinedJSON())
	require.NoError(t, err)

	out := logs.String()
	assert.Contains(t, out, "NATS media event received")
	assert.Contains(t, out, "subject=media.events.peer.joined")
	assert.Contains(t, out, "event.type=peer.joined")
	assert.Contains(t, out, "event.room_id=room-123")
	assert.Contains(t, out, "event.device_id=device-456")
	assert.Contains(t, out, "existingPeerCount")
	assert.Empty(t, quality.calls)
}

func TestHandler_Handle_InvalidJSON_DoesNotPanic(t *testing.T) {
	logs := captureLogs(t)
	h := newHandler(nil)

	require.NotPanics(t, func() {
		err := h.Handle(context.Background(), "media.events.peer.joined", []byte("this-is-not-json"))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to decode NATS media event")
	})

	assert.Contains(t, logs.String(), "failed to decode NATS media event")
}

func TestHandler_Handle_EmptyType_WarnsAndContinues(t *testing.T) {
	logs := captureLogs(t)
	quality := &stubQuality{}
	h := newHandler(quality)
	raw, err := json.Marshal(map[string]any{
		"type":      "",
		"timestamp": "2026-08-11T10:00:00Z",
		"payload":   map[string]any{"foo": "bar"},
	})
	require.NoError(t, err)

	require.NoError(t, h.Handle(context.Background(), "media.events.unknown", raw))
	assert.Contains(t, logs.String(), "NATS media event has empty type")
	assert.Empty(t, quality.calls)
}

func TestHandler_Handle_UnknownEvent_IsAccepted(t *testing.T) {
	logs := captureLogs(t)
	quality := &stubQuality{}
	h := newHandler(quality)
	raw, err := json.Marshal(map[string]any{
		"type": "future.event",
		"payload": map[string]any{
			"foo": "bar",
		},
	})
	require.NoError(t, err)

	require.NoError(t, h.Handle(context.Background(), "media.events.future.event", raw))

	out := logs.String()
	assert.Contains(t, out, "NATS media event received")
	assert.Contains(t, out, "event.type=future.event")
	assert.Contains(t, out, "foo")
	assert.Empty(t, quality.calls)
}

func TestHandler_Handle_WildcardSubjects_AreAccepted(t *testing.T) {
	ts := time.Date(2026, 8, 11, 10, 0, 0, 0, time.UTC)

	cases := []struct {
		natsSubject string
		eventType   string
	}{
		{"media.events.peer.joined", "peer.joined"},
		{"media.events.peer.left", "peer.left"},
		{"media.events.producer.added", "producer.added"},
		{"media.events.room.created", "room.created"},
		{"media.events.worker.crashed", "worker.crashed"},
	}

	for _, tc := range cases {
		t.Run(tc.natsSubject, func(t *testing.T) {
			logs := captureLogs(t)
			quality := &stubQuality{}
			h := newHandler(quality)
			raw, err := json.Marshal(mediaevent.Event{
				Type:      tc.eventType,
				Timestamp: ts,
				Payload:   map[string]any{"ok": true},
			})
			require.NoError(t, err)

			require.NoError(t, h.Handle(context.Background(), tc.natsSubject, raw))

			out := logs.String()
			assert.Contains(t, out, "NATS media event received")
			assert.Contains(t, out, "subject="+tc.natsSubject)
			assert.True(t, strings.Contains(out, "event.type="+tc.eventType))
			assert.Empty(t, quality.calls)
		})
	}
}

func TestHandler_Handle_QualityDegraded_DelegatesPoor(t *testing.T) {
	quality := &stubQuality{}
	h := newHandler(quality)

	err := h.Handle(context.Background(), "media.events.producer.quality.degraded",
		qualityJSON("producer.quality.degraded", testRoomID, testDeviceID))
	require.NoError(t, err)

	require.Len(t, quality.calls, 1)
	assert.Equal(t, testRoomID, quality.calls[0].roomID)
	assert.Equal(t, testDeviceID, quality.calls[0].deviceID)
	assert.Equal(t, call.PeerConnectionQualityPoor, quality.calls[0].status)
}

func TestHandler_Handle_QualityRecovered_DelegatesGood(t *testing.T) {
	quality := &stubQuality{}
	h := newHandler(quality)

	err := h.Handle(context.Background(), "media.events.producer.quality.recovered",
		qualityJSON("producer.quality.recovered", testRoomID, testDeviceID))
	require.NoError(t, err)

	require.Len(t, quality.calls, 1)
	assert.Equal(t, call.PeerConnectionQualityGood, quality.calls[0].status)
}

func TestHandler_Handle_RoomCreated_StillLogOnly(t *testing.T) {
	logs := captureLogs(t)
	quality := &stubQuality{}
	h := newHandler(quality)

	raw, err := json.Marshal(mediaevent.Event{
		Type:     "room.created",
		RoomID:   testRoomID,
		DeviceID: testDeviceID,
		Payload:  map[string]any{"ok": true},
	})
	require.NoError(t, err)

	require.NoError(t, h.Handle(context.Background(), "media.events.room.created", raw))
	assert.Contains(t, logs.String(), "event.type=room.created")
	assert.Empty(t, quality.calls)
}

type qualityCall struct {
	roomID   string
	deviceID string
	status   call.PeerConnectionQuality
}

type stubQuality struct {
	calls []qualityCall
}

func (s *stubQuality) FanOut(_ context.Context, callRoomID, deviceID string, status call.PeerConnectionQuality) {
	s.calls = append(s.calls, qualityCall{roomID: callRoomID, deviceID: deviceID, status: status})
}
