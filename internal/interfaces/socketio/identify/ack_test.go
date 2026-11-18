package identify

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// goldenAckJSON locks the IDENTIFY_ACK data block: key names and key
// order. Any change here is a wire change for every client.
const goldenAckJSON = `{"profile":{"id":"user-golden"},"config":{"socket":{"timestamp":1760000000,"heartbeatIntervalMilliSeconds":30500,"initialDelayMilliseconds":1000,"maxDelayMilliseconds":30000,"backoffMultiplier":1.5,"jitterPercentage":20,"maxAttempts":10},"contacts":{"maxPhoneNumbers":500},"chat":{"directMessageEditWindowMinutes":15,"groupMessageInfoWindowDays":7,"fileRetentionDays":60},"call":{"incomingMissedAfterSeconds":45}},"devices":["device-2","device-3"],"messageStates":[],"chatStates":[{"chatId":"chat-a","peerSeenMsgId":"ps-a","peerDeliveredMsgId":"pd-a","mySeenMsgId":"ms-a","myDeliveredMsgId":"md-a","unreadCount":3,"pinnedMsgIds":[],"locked":false,"archived":false,"pinned":false},{"chatId":"chat-b","peerSeenMsgId":"ps-b","peerDeliveredMsgId":"pd-b","mySeenMsgId":"ms-b","myDeliveredMsgId":"md-b","unreadCount":7,"pinnedMsgIds":[],"locked":false,"archived":false,"pinned":false}],"chatStatesNextUpdatedAfterMs":1760000060000}`

func TestIdentifyAckData_GoldenJSON(t *testing.T) {
	ack := IdentifyAckData{
		Profile: IdentifyAckProfile{ID: "user-golden"},
		Config: IdentifyAckConfig{
			Socket: IdentifyAckSocketConfig{
				Timestamp:                     1_760_000_000,
				HeartbeatIntervalMilliSeconds: 30500,
				InitialDelayMilliseconds:      1000,
				MaxDelayMilliseconds:          30000,
				BackoffMultiplier:             1.5,
				JitterPercentage:              20,
				MaxAttempts:                   10,
			},
			Contacts: IdentifyAckContactsConfig{MaxPhoneNumbers: 500},
			Chat: IdentifyAckChatConfig{
				DirectMessageEditWindowMinutes: 15,
				GroupMessageInfoWindowDays:     7,
				FileRetentionDays:              60,
			},
			Call: IdentifyAckCallConfig{IncomingMissedAfterSeconds: 45},
		},
		Devices:       []string{"device-2", "device-3"},
		MessageStates: []struct{}{},
		ChatStates: []IdentifyAckChatState{
			{ChatID: "chat-a", PeerSeenMsgID: "ps-a", PeerDeliveredMsgID: "pd-a", MySeenMsgID: "ms-a", MyDeliveredMsgID: "md-a", UnreadCount: 3, PinnedMsgIDs: []string{}},
			{ChatID: "chat-b", PeerSeenMsgID: "ps-b", PeerDeliveredMsgID: "pd-b", MySeenMsgID: "ms-b", MyDeliveredMsgID: "md-b", UnreadCount: 7, PinnedMsgIDs: []string{}},
		},
		ChatStatesNextUpdatedAfterMs: 1_760_000_060_000,
	}

	raw, err := json.Marshal(ack)
	require.NoError(t, err)
	assert.Equal(t, goldenAckJSON, string(raw))
}

// distinctAckCfg gives every field its own value, so a field wired to
// the wrong slot shows up as a mismatch.
var distinctAckCfg = AckConfig{
	HeartbeatIntervalMs:            30000,
	InitialDelayMs:                 1001,
	MaxDelayMs:                     30002,
	BackoffMultiplier:              1.75,
	JitterPercentage:               23,
	MaxAttempts:                    14,
	ContactsMaxPhoneNumbers:        505,
	DirectMessageEditWindowMinutes: 16,
	GroupMessageInfoWindowDays:     9,
	FileRetentionDays:              61,
	CallIncomingMissedAfterSeconds: 47,
}

func TestBuildAck_MapsEveryField(t *testing.T) {
	h := &Handler{ackCfg: distinctAckCfg}
	devices := []string{"device-2", "device-3"}
	chats := []IdentifyAckChatState{{ChatID: "chat-a", UnreadCount: 2}}

	got := h.buildAck("user-build", devices, chats, 1_760_000_060_000)

	assert.Equal(t, IdentifyAckProfile{ID: "user-build"}, got.Profile)
	assert.Equal(t, devices, got.Devices)
	assert.Equal(t, []struct{}{}, got.MessageStates)
	assert.Equal(t, chats, got.ChatStates)
	assert.Equal(t, int64(1_760_000_060_000), got.ChatStatesNextUpdatedAfterMs)

	sock := got.Config.Socket
	assert.Equal(t, 1001, sock.InitialDelayMilliseconds)
	assert.Equal(t, 30002, sock.MaxDelayMilliseconds)
	assert.Equal(t, 1.75, sock.BackoffMultiplier)
	assert.Equal(t, 23, sock.JitterPercentage)
	assert.Equal(t, 14, sock.MaxAttempts)
	assert.GreaterOrEqual(t, sock.HeartbeatIntervalMilliSeconds, 30000+heartbeatJitterMinMs)
	assert.LessOrEqual(t, sock.HeartbeatIntervalMilliSeconds, 30000+heartbeatJitterMaxMs)
	assert.Equal(t, IdentifyAckContactsConfig{MaxPhoneNumbers: 505}, got.Config.Contacts)
	assert.Equal(t, IdentifyAckChatConfig{
		DirectMessageEditWindowMinutes: 16,
		GroupMessageInfoWindowDays:     9,
		FileRetentionDays:              61,
	}, got.Config.Chat)
	assert.Equal(t, IdentifyAckCallConfig{IncomingMissedAfterSeconds: 47}, got.Config.Call)
}

func TestBuildAck_TimestampIsNow(t *testing.T) {
	h := &Handler{ackCfg: distinctAckCfg}

	before := time.Now().Unix()
	got := h.buildAck("user-build", []string{}, []IdentifyAckChatState{}, 0)
	after := time.Now().Unix()

	assert.GreaterOrEqual(t, got.Config.Socket.Timestamp, before)
	assert.LessOrEqual(t, got.Config.Socket.Timestamp, after)
}

func TestHeartbeatIntervalWithJitterMs_StaysInRange(t *testing.T) {
	const base = 30000
	h := &Handler{ackCfg: AckConfig{HeartbeatIntervalMs: base}}

	for range 1000 {
		got := h.heartbeatIntervalWithJitterMs()
		require.GreaterOrEqual(t, got, base+100)
		require.LessOrEqual(t, got, base+999)
	}
}

func TestIdentifyAckData_ChatStatesJSON(t *testing.T) {
	raw, err := json.Marshal(IdentifyAckData{ChatStates: []IdentifyAckChatState{}})
	require.NoError(t, err)

	s := string(raw)
	assert.Contains(t, s, `"chatStates":[]`)
	assert.Contains(t, s, `"chatStatesNextUpdatedAfterMs":0`)

	var top map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &top))
	keys := make([]string, 0, len(top))
	for k := range top {
		keys = append(keys, k)
	}
	assert.ElementsMatch(t, []string{"profile", "config", "devices", "messageStates", "chatStates", "chatStatesNextUpdatedAfterMs"}, keys)
}

func TestBuildAck_MessageStatesIsEmptyArray(t *testing.T) {
	h := &Handler{ackCfg: distinctAckCfg}

	raw, err := json.Marshal(h.buildAck("user-build", []string{}, []IdentifyAckChatState{}, 0))
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"messageStates":[]`)
}

func TestIdentifyAckChatState_JSONKeepsEmptyFields(t *testing.T) {
	raw, err := json.Marshal(IdentifyAckChatState{ChatID: "chat-1", PinnedMsgIDs: []string{}})
	require.NoError(t, err)

	var got map[string]any
	require.NoError(t, json.Unmarshal(raw, &got))
	assert.Equal(t, map[string]any{
		"chatId":             "chat-1",
		"peerSeenMsgId":      "",
		"peerDeliveredMsgId": "",
		"mySeenMsgId":        "",
		"myDeliveredMsgId":   "",
		"unreadCount":        float64(0),
		"pinnedMsgIds":       []any{},
		"locked":             false,
		"archived":           false,
		"pinned":             false,
	}, got)
}
