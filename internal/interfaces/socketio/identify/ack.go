package identify

import (
	"math/rand/v2"
	"time"
)

const (
	// Heartbeat jitter bounds in milliseconds, INCLUSIVE. A random
	// value in [heartbeatJitterMinMs, heartbeatJitterMaxMs] is ADDED
	// to the (env-configured) base interval per IDENTIFY_ACK so a wave
	// of clients that connected together don't align their heartbeat
	// ticks onto the same instant (thundering-herd spread). With a
	// 30000ms base the emitted heartbeatIntervalMilliSeconds lands in
	// [30100, 30999].
	heartbeatJitterMinMs = 100
	heartbeatJitterMaxMs = 999
)

// AckConfig is the env-sourced IDENTIFY_ACK config block — the
// client's connection-lifecycle tuning. Injected as ONE value so the
// interfaces-layer handler stays free of the infrastructure config
// package; the composition root's provideIdentifyAckConfig maps
// config.IdentifyConfig onto it.
//
// HeartbeatIntervalMs is the BASE interval; the handler adds a fixed
// [100,999]ms jitter at emit time (see heartbeatIntervalWithJitterMs).
// The remaining fields are passed through to the wire verbatim — they
// describe the client's reconnect backoff policy and the gateway does
// not act on them itself.
type AckConfig struct {
	HeartbeatIntervalMs     int
	InitialDelayMs          int
	MaxDelayMs              int
	BackoffMultiplier       float64
	JitterPercentage        int
	MaxAttempts             int
	ContactsMaxPhoneNumbers int

	DirectMessageEditWindowMinutes int
	GroupMessageInfoWindowDays     int
	FileRetentionDays              int

	CallIncomingMissedAfterSeconds int
}

// IdentifyAckProfile is the only session data that crosses the wire.
// The rest of UserSessionData (Role, RealIP, …) is server-internal.
type IdentifyAckProfile struct {
	ID string `json:"id"`
}

// IdentifyAckSocketConfig carries protocol-tuning constants the client
// uses to drive its connection lifecycle: the heartbeat cadence and the
// reconnect backoff policy. All values are env-sourced (see
// config.IdentifyConfig) except heartbeatIntervalMilliSeconds, which is
// the env base plus per-ack jitter.
type IdentifyAckSocketConfig struct {
	Timestamp                     int64   `json:"timestamp"`
	HeartbeatIntervalMilliSeconds int     `json:"heartbeatIntervalMilliSeconds"`
	InitialDelayMilliseconds      int     `json:"initialDelayMilliseconds"`
	MaxDelayMilliseconds          int     `json:"maxDelayMilliseconds"`
	BackoffMultiplier             float64 `json:"backoffMultiplier"`
	JitterPercentage              int     `json:"jitterPercentage"`
	MaxAttempts                   int     `json:"maxAttempts"`
}

// IdentifyAckContactsConfig is the contacts-sync advisory advertised
// on IDENTIFY_ACK.config.contacts. MaxPhoneNumbers is the max phone
// numbers the client may send in one contacts-sync request.
type IdentifyAckContactsConfig struct {
	MaxPhoneNumbers int `json:"maxPhoneNumbers"`
}

// IdentifyAckChatConfig is the chat-feature config advertised on
// IDENTIFY_ACK.config.chat. DirectMessageEditWindowMinutes is how many
// minutes after sending a DIRECT message its sender may still edit it.
// GroupMessageInfoWindowDays is how many days after a group message is
// stored the client may call group:message:info for it.
// FileRetentionDays is how many days uploaded chat files remain
// available on the server.
type IdentifyAckChatConfig struct {
	DirectMessageEditWindowMinutes int `json:"directMessageEditWindowMinutes"`
	GroupMessageInfoWindowDays     int `json:"groupMessageInfoWindowDays"`
	FileRetentionDays              int `json:"fileRetentionDays"`
}

// IdentifyAckCallConfig is the call-feature config advertised on
// IDENTIFY_ACK.config.call. IncomingMissedAfterSeconds is how many
// seconds after a call started (call:incoming timestamp) the client
// shows a replayed call:incoming as missed without asking call:status.
type IdentifyAckCallConfig struct {
	IncomingMissedAfterSeconds int `json:"incomingMissedAfterSeconds"`
}

// IdentifyAckConfig is the IDENTIFY_ACK config block. It namespaces the
// socket protocol-tuning constants under a "socket" key, contacts-sync
// limits under "contacts", chat-feature config under "chat", and
// call-feature config under "call".
type IdentifyAckConfig struct {
	Socket   IdentifyAckSocketConfig   `json:"socket"`
	Contacts IdentifyAckContactsConfig `json:"contacts"`
	Chat     IdentifyAckChatConfig     `json:"chat"`
	Call     IdentifyAckCallConfig     `json:"call"`
}

// IdentifyAckChatState is one chat as the connecting user sees it.
// peer* is how far the other participant got with my messages (ticks);
// my* is how far my own devices got with messages sent to me. An empty
// id means that cursor has never moved. pinnedMsgIds is [] when
// nothing is pinned (never null). locked / archived / pinned are
// always present, including false (no omitempty).
type IdentifyAckChatState struct {
	ChatID             string   `json:"chatId"`
	PeerSeenMsgID      string   `json:"peerSeenMsgId"`
	PeerDeliveredMsgID string   `json:"peerDeliveredMsgId"`
	MySeenMsgID        string   `json:"mySeenMsgId"`
	MyDeliveredMsgID   string   `json:"myDeliveredMsgId"`
	UnreadCount        int64    `json:"unreadCount"`
	PinnedMsgIDs       []string `json:"pinnedMsgIds"`
	Locked             bool     `json:"locked"`
	Archived           bool     `json:"archived"`
	Pinned             bool     `json:"pinned"`
}

// IdentifyAckData is the data block of the IDENTIFY_ACK envelope.
// The full wire shape (matching every other server→client frame
// in this gateway) is response.Success(EventIdentifyAck, IdentifyAckData):
//
//	{
//	  "event": "IDENTIFY_ACK",
//	  "status": "success",
//	  "data": {
//	    profile: { id: ... },
//	    config: {
//	      socket: { ... },
//	      contacts: { maxPhoneNumbers },
//	      chat: { directMessageEditWindowMinutes, groupMessageInfoWindowDays, fileRetentionDays },
//	      call: { incomingMissedAfterSeconds },
//	    },
//	    devices: [...],
//	    messageStates: [],
//	    chatStates: [
//	      { chatId, peerSeenMsgId, peerDeliveredMsgId,
//	        mySeenMsgId, myDeliveredMsgId, unreadCount, pinnedMsgIds,
//	        locked, archived, pinned },
//	    ],
//	    chatStatesNextUpdatedAfterMs: 1760000000000
//	  }
//	}
//
// Devices is the SAME shape as GET_MY_DEVICES_ACK's data.devices —
// the OTHER device IDs of the connected user (current device
// excluded); never null (see fetchOtherDevices). Inlining it here
// saves the client a round-trip on connect.
//
// ChatStates is the user's chats changed after the client's
// chatStatesUpdatedAfterMs (all of them for 0), from
// ChatStateService.GetChatStates; never null. ChatStatesNextUpdatedAfterMs
// is the token the client sends on its next IDENTIFY. On a failed read
// ChatStates is [] and the token is the client's own, so the next
// IDENTIFY asks for the same window again (see fetchChatStates).
//
// MessageStates is deprecated and always []: it keeps the key for
// clients that still read it until they move to chatStates. Remove it
// once no client reads it.
//
// Field order is the JSON key order on the wire. If an e2ee handshake
// field is ever added, it carries real key material; do NOT
// re-introduce empty placeholders.
type IdentifyAckData struct {
	Profile                      IdentifyAckProfile     `json:"profile"`
	Config                       IdentifyAckConfig      `json:"config"`
	Devices                      []string               `json:"devices"`
	MessageStates                []struct{}             `json:"messageStates"`
	ChatStates                   []IdentifyAckChatState `json:"chatStates"`
	ChatStatesNextUpdatedAfterMs int64                  `json:"chatStatesNextUpdatedAfterMs"`
}

// heartbeatIntervalWithJitterMs returns the env-configured base
// heartbeat interval plus a random jitter in [heartbeatJitterMinMs,
// heartbeatJitterMaxMs] (inclusive). math/rand/v2's top-level
// generator is auto-seeded and safe for concurrent use, so no per-call
// seeding is needed.
func (h *Handler) heartbeatIntervalWithJitterMs() int {
	span := heartbeatJitterMaxMs - heartbeatJitterMinMs + 1 // 900 possible values
	return h.ackCfg.HeartbeatIntervalMs + heartbeatJitterMinMs + rand.IntN(span)
}

// buildAck assembles IDENTIFY_ACK.data. Only the user id leaves the
// session; timestamp and heartbeat jitter are fresh per call.
func (h *Handler) buildAck(userID string, devices []string, chats []IdentifyAckChatState, chatsNext int64) IdentifyAckData {
	return IdentifyAckData{
		Profile: IdentifyAckProfile{ID: userID},
		Config: IdentifyAckConfig{
			Socket: IdentifyAckSocketConfig{
				Timestamp:                     time.Now().Unix(),
				HeartbeatIntervalMilliSeconds: h.heartbeatIntervalWithJitterMs(),
				InitialDelayMilliseconds:      h.ackCfg.InitialDelayMs,
				MaxDelayMilliseconds:          h.ackCfg.MaxDelayMs,
				BackoffMultiplier:             h.ackCfg.BackoffMultiplier,
				JitterPercentage:              h.ackCfg.JitterPercentage,
				MaxAttempts:                   h.ackCfg.MaxAttempts,
			},
			Contacts: IdentifyAckContactsConfig{
				MaxPhoneNumbers: h.ackCfg.ContactsMaxPhoneNumbers,
			},
			Chat: IdentifyAckChatConfig{
				DirectMessageEditWindowMinutes: h.ackCfg.DirectMessageEditWindowMinutes,
				GroupMessageInfoWindowDays:     h.ackCfg.GroupMessageInfoWindowDays,
				FileRetentionDays:              h.ackCfg.FileRetentionDays,
			},
			Call: IdentifyAckCallConfig{
				IncomingMissedAfterSeconds: h.ackCfg.CallIncomingMissedAfterSeconds,
			},
		},
		Devices:                      devices,
		MessageStates:                []struct{}{},
		ChatStates:                   chats,
		ChatStatesNextUpdatedAfterMs: chatsNext,
	}
}
