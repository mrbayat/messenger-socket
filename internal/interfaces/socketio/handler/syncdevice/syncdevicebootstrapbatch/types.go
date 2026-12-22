package syncdevicebootstrapbatch

import (
	"encoding/json"

	"socket-gateway-service/internal/domain/chat"
)

// This file holds the wire shapes only. What each field must look like
// is decided elsewhere:
//
//   - validate.go      rules every conversation / message shares
//   - rules_direct.go  rules of DIRECT conversations
//   - rules_group.go   rules of GROUP conversations
//
// Pointer fields encode presence on the wire: a missing field decodes
// to nil, so "not sent" stays distinguishable from a zero value.

// batchPayload is the inbound wire shape.
//
// ClientState is optional E2EE client state (lock password, …). When
// present it is allowed only on batchIndex 1 and persists with the
// batch blob for web get:conversions.
type batchPayload struct {
	SessionID      string         `json:"sessionId"`
	TargetDeviceID string         `json:"targetDeviceId"`
	BatchIndex     *int           `json:"batchIndex"`
	Conversations  []conversation `json:"conversations"`
	ClientState    *clientState   `json:"clientState,omitempty"`
}

// clientState is optional encrypted user state seeded to a new web
// device on the first bootstrap batch. LockState is opaque
// standard-base64 ciphertext; the gateway never decrypts.
//
// Extensible: add new ciphertext keys here later.
type clientState struct {
	LockState string `json:"lockState,omitempty"`
}

// conversation is one conversation of the batch. Conversations are
// forwarded to the service as a JSON document, so every field here
// rides along when sent.
//
// ChatType selects the rule set the conversation and its messages are
// held to (see chatRules); missing / empty means DIRECT.
type conversation struct {
	ConversationID        string         `json:"conversationId"`
	ChatType              chat.ChatType  `json:"chatType,omitempty"`
	ReceiverUserID        string         `json:"receiverUserId,omitempty"`
	ReceiverDisplayName   string         `json:"receiverDisplayName,omitempty"`
	FolderIds             []string       `json:"folderIds,omitempty"`
	ReceiverUnreadMessage *int           `json:"receiverUnreadMessage,omitempty"`
	Messages              []batchMessage `json:"messages"`
}

// batchMessage is one E2E-ciphertext message.
//
// MessageType decodes from a JSON string or number (flexString): DIRECT
// sends a word, GROUP a numeric kind code. SystemPayload is kept opaque
// (never inspected beyond its JSON kind).
type batchMessage struct {
	MessageID        string          `json:"messageId"`
	MessageType      flexString      `json:"messageType"`
	MessageStatus    string          `json:"messageStatus,omitempty"`
	ReplyToMessageID *string         `json:"replyToMessageId,omitempty"`
	IsForward        bool            `json:"isForward,omitempty"`
	IsOutgoing       *bool           `json:"isOutgoing"`
	Ciphertext       string          `json:"ciphertext"`
	Timestamp        *int64          `json:"timestamp"`
	CanSeen          bool            `json:"canSeen,omitempty"`
	IsDeleted        bool            `json:"isDeleted,omitempty"`
	SystemPayload    json.RawMessage `json:"systemPayload,omitempty"`
}

// hasSystemPayload reports whether the message carries a systemPayload
// value. An explicit JSON null counts as "none", exactly like an
// omitted field.
func (m batchMessage) hasSystemPayload() bool {
	return len(m.SystemPayload) > 0 && !isJSONNull(m.SystemPayload)
}

// dataFrame is the data block of the sync:device:bootstrap:batch:ack
// frame relayed to the web client (rides inside the standard
// {event, status, data} envelope). Conversations stay server-side
// (persisted by the service); they are not forwarded to web.
type dataFrame struct {
	SessionID   string `json:"sessionId"`
	BatchIndex  int    `json:"batchIndex"`
	IsLastBatch bool   `json:"isLastBatch"`
}

// batchAckData is the data block of the sync:device:bootstrap:batch:ack
// frame sent back to the sender (mobile) socket. nextBatchIndex is the
// session's post-increment cursor; batchIndex echoes the index just sent;
// isLastBatch is the SAME value relayed to web for this batchIndex.
type batchAckData struct {
	SessionID      string `json:"sessionId"`
	NextBatchIndex int    `json:"nextBatchIndex"`
	TargetDeviceID string `json:"targetDeviceId"`
	BatchIndex     int    `json:"batchIndex"`
	IsLastBatch    bool   `json:"isLastBatch"`
}

// syncErrorData is the data block of a sync:error frame.
type syncErrorData struct {
	Code string `json:"code"`
}
