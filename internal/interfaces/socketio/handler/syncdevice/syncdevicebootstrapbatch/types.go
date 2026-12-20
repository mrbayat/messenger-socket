package syncdevicebootstrapbatch

import (
	"encoding/json"
	"fmt"

	"socket-gateway-service/internal/domain/chat"
)

// batchPayload is the inbound wire shape.
//
// BatchIndex is a *int so a MISSING field (nil) is distinguishable from a
// legitimate 0 — the spec requires it present and non-negative.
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
// device on the first bootstrap batch. LockState is optional opaque
// standard-base64 ciphertext (empty OK); the gateway never decrypts.
//
// Extensible: add new ciphertext keys here later. When LockState is
// non-empty it must be valid standard base64.
type clientState struct {
	LockState string `json:"lockState,omitempty"`
}

// conversation / batchMessage mirror the nested inbound payload shape.
// Conversations are forwarded to the service as an opaque JSON document,
// so optional client fields ride along when sent.
//
// ChatType is optional: DIRECT or GROUP when present; missing / empty
// defaults to DIRECT (clients do not send it yet). CHANNEL is not
// accepted on this event.
// ReceiverUserID is required (UUIDv7) when the chat is DIRECT; for
// GROUP it is optional (missing / empty OK), but when sent non-empty
// it must still be a valid UUIDv7.
// ReceiverDisplayName is optional (missing / empty OK; omitempty).
// FolderIds is optional (omit entirely OK). If present it must be a
// non-empty array of UUIDv7 folder ids (empty [] is rejected).
// ReceiverUnreadMessage is required for DIRECT (pointer so missing ≠ 0;
// 0 is valid) and optional for GROUP; when present it must be
// non-negative for either type.
type conversation struct {
	ConversationID        string         `json:"conversationId"`
	ChatType              chat.ChatType  `json:"chatType,omitempty"`
	ReceiverUserID        string         `json:"receiverUserId,omitempty"`
	ReceiverDisplayName   string         `json:"receiverDisplayName,omitempty"`
	FolderIds             []string       `json:"folderIds,omitempty"`
	ReceiverUnreadMessage *int           `json:"receiverUnreadMessage,omitempty"`
	Messages              []batchMessage `json:"messages"`
}

// chatTypeOrDefault resolves the effective chat type: a missing /
// empty chatType means DIRECT (the pre-chatType contract). Any other
// value is returned as-is for validation to judge.
func (c conversation) chatTypeOrDefault() chat.ChatType {
	if c.ChatType == "" {
		return chat.ChatTypeDirect
	}
	return c.ChatType
}

// batchMessage is one E2E-ciphertext message. Pointer fields encode
// presence on the wire: IsOutgoing / Timestamp are *required* (a
// missing field decodes to nil and is rejected by validPayload), while
// ReplyToMessageID is *optional* — `omitempty` keeps it off the wire
// unless the message is a reply. MessageStatus is optional too (SENT /
// DELIVERED / READ when present). IsForward, CanSeen, and IsDeleted are
// optional booleans: omitted / false stays off the forwarded document
// (omitempty); explicit true is preserved.
//
// MessageType is chat-type dependent: for DIRECT conversations it is
// one of the chat.MessageType words ("text", "image", …); for GROUP
// conversations it is a chat.GroupMessageKind code (1..4). Group
// clients may send the code as a JSON number or string — flexString
// accepts both and the forwarded document always carries the string
// form.
//
// SystemPayload is optional and GROUP-only: when present it must be a
// JSON object, kept opaque (never inspected) and forwarded as-is. On a
// non-GROUP conversation it is NOT processed — the handler strips it
// from the forwarded document instead of rejecting the batch.
type batchMessage struct {
	MessageID        string     `json:"messageId"`
	MessageType      flexString `json:"messageType"`
	MessageStatus    string     `json:"messageStatus,omitempty"`
	ReplyToMessageID *string    `json:"replyToMessageId,omitempty"`
	// IsForward is optional; omitted / false means not a forward.
	IsForward  bool   `json:"isForward,omitempty"`
	IsOutgoing *bool  `json:"isOutgoing"`
	Ciphertext string `json:"ciphertext"`
	Timestamp  *int64 `json:"timestamp"`
	// CanSeen is optional; omitted / false means canSeen is not set.
	CanSeen bool `json:"canSeen,omitempty"`
	// IsDeleted is optional; omitted / false means the message is not
	// marked deleted. Explicit true is preserved in the forwarded document.
	IsDeleted bool `json:"isDeleted,omitempty"`
	// SystemPayload is optional, GROUP-only, opaque (see type comment).
	SystemPayload json.RawMessage `json:"systemPayload,omitempty"`
}

// isJSONObject reports whether raw is a JSON object ({...}). Used to
// keep systemPayload an object without decoding it.
func isJSONObject(raw json.RawMessage) bool {
	for _, b := range raw {
		switch b {
		case ' ', '\t', '\n', '\r':
			continue
		case '{':
			return true
		default:
			return false
		}
	}
	return false
}

// isJSONNull reports whether raw is the JSON null literal. An explicit
// null systemPayload is treated exactly like an omitted one.
func isJSONNull(raw json.RawMessage) bool {
	i := 0
	for i < len(raw) {
		switch raw[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return string(raw[i:]) == "null"
		}
	}
	return false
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

// flexString decodes from a JSON string OR a JSON number, keeping the
// value as its string form ("1" for 1). It marshals as a plain JSON
// string, so the document forwarded to the service always carries the
// normalised string shape whichever shape the client sent. Needed for
// messageType, where GROUP clients send a numeric kind code while
// DIRECT clients send a word.
type flexString string

// UnmarshalJSON implements the string-or-number decode.
func (f *flexString) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err == nil {
		*f = flexString(s)
		return nil
	}
	var n json.Number
	if err := json.Unmarshal(b, &n); err == nil {
		*f = flexString(n.String())
		return nil
	}
	return fmt.Errorf("must be a string or a number, got %s", string(b))
}
