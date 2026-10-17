package syncdevicebootstrapbatch

import "encoding/json"

// batchPayload is the inbound wire shape.
//
// BatchIndex is a *int so a MISSING field (nil) is distinguishable from a
// legitimate 0 — the spec requires it present and non-negative.
type batchPayload struct {
	SessionID      string         `json:"sessionId"`
	TargetDeviceID string         `json:"targetDeviceId"`
	BatchIndex     *int           `json:"batchIndex"`
	Conversations  []conversation `json:"conversations"`
}

// conversation / batchMessage mirror the nested inbound payload shape.
//
// ReceiverDisplayName is optional: missing / empty is accepted by
// validPayload, omitempty keeps it off the wire when unset, and because
// conversations are persisted as an opaque JSON blob
// (json.Marshal → BootstrapBatch Redis key) the field is stored alongside
// the other conversation fields whenever the client sends it.
//
// ReceiverUnreadMessage is required (pointer so a missing field is
// distinguishable from 0). 0 is a valid unread count; negatives are
// rejected. It is persisted on the same BootstrapBatch Redis blob.
type conversation struct {
	ConversationID        string         `json:"conversationId"`
	ReceiverUserID        string         `json:"receiverUserId"`
	ReceiverDisplayName   string         `json:"receiverDisplayName,omitempty"`
	ReceiverUnreadMessage *int           `json:"receiverUnreadMessage"`
	Messages              []batchMessage `json:"messages"`
}

// batchMessage is one E2E-ciphertext message. Pointer fields encode
// presence on the wire: IsForward / IsOutgoing / Timestamp are
// *required* (a missing field decodes to nil and is rejected by
// validPayload), while ReplyToMessageID is *optional* — `omitempty`
// keeps it off the wire unless the message is a reply, so it
// round-trips to the web client unchanged. MessageStatus is optional
// too (SENT / DELIVERED / READ when present; omitempty keeps it off the
// persisted blob when unset). CanSeen is optional and defaults to true
// when absent (see UnmarshalJSON). IsDeleted is optional and defaults
// to false when absent (omitempty keeps false off the persisted blob).
type batchMessage struct {
	MessageID        string  `json:"messageId"`
	MessageType      string  `json:"messageType"`
	MessageStatus    string  `json:"messageStatus,omitempty"`
	ReplyToMessageID *string `json:"replyToMessageId,omitempty"`
	IsForward        *bool   `json:"isForward"`
	IsOutgoing       *bool   `json:"isOutgoing"`
	Ciphertext       string  `json:"ciphertext"`
	Timestamp        *int64  `json:"timestamp"`
	// CanSeen defaults to true when the client omits the field. Explicit
	// false is preserved. Same meaning as DIRECT_MESSAGE_SEND's canSeen.
	CanSeen bool `json:"canSeen"`
	// IsDeleted is optional; omitted / false means the message is not
	// marked deleted. Explicit true is preserved on the Redis blob.
	IsDeleted bool `json:"isDeleted,omitempty"`
}

// UnmarshalJSON pre-sets CanSeen=true so a missing wire field stays true
// (json.Unmarshal leaves unset fields untouched after the pre-set).
func (m *batchMessage) UnmarshalJSON(data []byte) error {
	type alias batchMessage
	aux := alias{CanSeen: true}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	*m = batchMessage(aux)
	return nil
}

// dataFrame is the data block of the sync:device:bootstrap:batch:ack
// frame relayed to the web client (rides inside the standard
// {event, status, data} envelope). Conversations stay server-side
// (persisted on the batch key); they are not forwarded to web.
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
