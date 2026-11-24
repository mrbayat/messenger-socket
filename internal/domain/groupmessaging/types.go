// Package groupmessaging holds pure domain types for the gateway's
// outbound GroupMessagingClient (group-messaging-service). It is
// deliberately separate from internal/domain/group (group-service
// roster). No infrastructure imports.
package groupmessaging

// DeviceEnvelope is one recipient's SKDM distribution for a send,
// put-keys, or edit call.
type DeviceEnvelope struct {
	RecipientUserID   string
	RecipientDeviceID string
	SKDM              []byte
}

// Group message_type values on send / list / receive.
const (
	MessageTypeBody   int32 = 1
	MessageTypeDelete int32 = 2
	MessageTypeEdit   int32 = 3
	MessageTypeStatus int32 = 4
)

// SendRequest is the domain input for SendGroupMessage.
// MessageType: 0/unset or 1 = body, 4 = status. GMS rejects 2/3.
type SendRequest struct {
	GroupID         string
	ClientMessageID string
	Epoch           int32
	ParticipantHash []byte
	Ciphertext      []byte
	MessageType     int32
	Distributions   []DeviceEnvelope
	SenderUserID    string
	SenderDeviceID  string
}

// SendResponse is the domain output of SendGroupMessage.
// UserIDs is the active GMS roster that accepted the write
// (canonical sort). Empty on an idempotent replay. Never nil.
// Revision is always 0 on a body row.
type SendResponse struct {
	MessageID string
	SentAtMs  int64
	Epoch     int32
	UserIDs   []string
	Revision  int32
}

// SenderKeyQuery asks for one (group, sender device, epoch) SKDM.
type SenderKeyQuery struct {
	GroupID        string
	SenderDeviceID string
	Epoch          int32
}

// GetSenderKeysRequest is the domain input for GetSenderKeys.
type GetSenderKeysRequest struct {
	RecipientUserID   string
	RecipientDeviceID string
	Queries           []SenderKeyQuery
}

// SenderKeyRecord is one hit from GetSenderKeys.
type SenderKeyRecord struct {
	GroupID        string
	SenderDeviceID string
	Epoch          int32
	SenderUserID   string
	SKDM           []byte
}

// GetSenderKeysResponse holds hits only. Keys is never nil — an empty
// answer is an empty slice.
type GetSenderKeysResponse struct {
	Keys []SenderKeyRecord
}

// PutSenderKeysRequest is the domain input for PutSenderKeys.
type PutSenderKeysRequest struct {
	GroupID         string
	Epoch           int32
	ParticipantHash []byte
	Distributions   []DeviceEnvelope
	SenderUserID    string
	SenderDeviceID  string
}

// PutSenderKeysResponse is the domain output of PutSenderKeys.
type PutSenderKeysResponse struct {
	Epoch   int32
	Written int32
}

// DeleteRequest is the domain input for DeleteGroupMessage (batch).
type DeleteRequest struct {
	GroupID          string
	TargetMessageIDs []string
	SenderUserID     string
	SenderDeviceID   string
}

// DeleteItem is one target outcome. Error is empty on success;
// otherwise MessageID is empty and SentAtMs / Epoch / Revision are 0.
// Revision is target.revision+1 on success.
type DeleteItem struct {
	TargetMessageID string
	MessageID       string
	SentAtMs        int64
	Epoch           int32
	Error           string
	Revision        int32
}

// DeleteResponse is the domain output of DeleteGroupMessage.
// Items is never nil on success. UserIDs is the active GMS
// roster when this call wrote at least one new DELETE row.
// Empty on all-replay / all-item-error. Never nil.
type DeleteResponse struct {
	Items   []DeleteItem
	UserIDs []string
}

// HideRequest is the domain input for HideGroupMessages (delete-for-me).
// UserID and DeviceID come from the socket session.
type HideRequest struct {
	GroupID          string
	TargetMessageIDs []string
	UserID           string
	DeviceID         string
}

// HideResponse is the domain output of HideGroupMessages.
// TargetMessageIDs are the canonical stored ids (first-seen order);
// never nil on success.
type HideResponse struct {
	TargetMessageIDs []string
}

// ClearRequest is the domain input for ClearGroupMessages (clear chat for
// me). UserID and DeviceID come from the socket session.
type ClearRequest struct {
	GroupID  string
	UserID   string
	DeviceID string
}

// ClearResponse is the domain output of ClearGroupMessages: the stored
// personal watermark. ClearedBefore is a canonical TIMEUUID.
type ClearResponse struct {
	ClearedBefore string
	ClearedAtMs   int64
}

// MarkReadRequest is the domain input for MarkGroupRead. UserID and
// DeviceID come from the socket session. GMS advances the watermark to
// the group tip (or keeps the stored mark when that is already newer).
type MarkReadRequest struct {
	GroupID  string
	UserID   string
	DeviceID string
}

// MarkReadResponse is the domain output of MarkGroupRead: the watermark
// now in force (group tip, or the stored mark when newer / no tip).
type MarkReadResponse struct {
	LastReadMessageID string
	LastReadAtMs      int64
}

// UnreadRequest is the domain input for GetGroupUnread. UserID and
// DeviceID come from the socket session. GroupIDs is already validated,
// trimmed, and deduplicated by the caller.
type UnreadRequest struct {
	UserID   string
	DeviceID string
	GroupIDs []string
}

// GroupUnreadItem is one group's derived badge. Capped means the real
// count may be higher and the client should render "N+".
// LastReadMessageID is empty when this user has no mark in the group;
// LastMessageID is empty when the group has no messages at all.
type GroupUnreadItem struct {
	GroupID           string
	UnreadCount       int64
	Capped            bool
	LastReadMessageID string
	LastMessageID     string
}

// UnreadResponse is the domain output of GetGroupUnread. Groups the
// caller is not an active member of are absent, so Items can be
// shorter than the request. Never nil.
type UnreadResponse struct {
	Items []GroupUnreadItem
}

// ListRequest is the domain input for ListGroupMessages. UserID and
// DeviceID come from the socket session. BeforeMessageID empty = first
// page. Limit 0 means the GMS default.
type ListRequest struct {
	UserID          string
	DeviceID        string
	GroupID         string
	BeforeMessageID string
	Limit           int32
}

// ListItem is one raw timeline row. Ciphertext is the raw blob (not
// base64). TargetMessageID is empty on a body row. Revision is 0 on
// body; target.revision+1 on edit/delete (legacy unset rows read as 0).
type ListItem struct {
	MessageID       string
	SentAtMs        int64
	MessageType     int32
	SenderUserID    string
	SenderDeviceID  string
	Epoch           int32
	Ciphertext      []byte
	TargetMessageID string
	Revision        int32
}

// ListResponse is one page. Items is never nil.
type ListResponse struct {
	Items   []ListItem
	HasMore bool
}

// AckDeliveredRequest is the domain input for AckGroupMessageDelivered.
// UserID is the recipient (session user); DeviceID is the session device.
type AckDeliveredRequest struct {
	GroupID    string
	MessageIDs []string
	UserID     string
	DeviceID   string
}

// AckDeliveredItem is one message outcome. Error is empty on success;
// MessageID is empty on a bad id.
type AckDeliveredItem struct {
	MessageID              string
	Applied                bool
	DeliveredCount         int32
	ExpectedRecipientCount int32
	Error                  string
}

// AckDeliveredResponse is the domain output of AckGroupMessageDelivered.
// Items is never nil; first-seen order after dedup.
type AckDeliveredResponse struct {
	Items []AckDeliveredItem
}

// AckReadRequest is the domain input for AckGroupMessageRead.
// UserID is the reader (session user); DeviceID is the session device.
type AckReadRequest struct {
	GroupID    string
	MessageIDs []string
	UserID     string
	DeviceID   string
}

// AckReadItem is one message outcome. Error is empty on success;
// MessageID is empty on a bad id.
type AckReadItem struct {
	MessageID              string
	Applied                bool
	DeliveredCount         int32
	ReadCount              int32
	ExpectedRecipientCount int32
	Error                  string
}

// AckReadResponse is the domain output of AckGroupMessageRead.
// Items is never nil; first-seen order after dedup.
type AckReadResponse struct {
	Items []AckReadItem
}

// ReceiptsRequest is the domain input for GetGroupMessageReceipts.
// UserID must be the message sender (session user); DeviceID is the
// session device.
type ReceiptsRequest struct {
	GroupID   string
	MessageID string
	UserID    string
	DeviceID  string
}

// ReceiptEntry is one recipient who delivered and/or read the message.
// ReadAtMs 0 means delivered but not read.
type ReceiptEntry struct {
	UserID        string
	DeliveredAtMs int64
	ReadAtMs      int64
}

// ReceiptsResponse is the domain output of GetGroupMessageReceipts.
// Recipients who never acknowledged are omitted. Receipts is never nil.
type ReceiptsResponse struct {
	MessageID string
	Receipts  []ReceiptEntry
}

// EditRequest is the domain input for EditGroupMessage.
type EditRequest struct {
	GroupID         string
	TargetMessageID string
	ClientMessageID string
	Epoch           int32
	ParticipantHash []byte
	Ciphertext      []byte
	Distributions   []DeviceEnvelope
	SenderUserID    string
	SenderDeviceID  string
}

// EditResponse is the domain output of EditGroupMessage.
// UserIDs is the active GMS roster that accepted the write
// (canonical sort). Empty on an idempotent replay. Never nil.
// Revision is target.revision+1.
type EditResponse struct {
	MessageID       string
	SentAtMs        int64
	Epoch           int32
	TargetMessageID string
	UserIDs         []string
	Revision        int32
}

// RosterFence is the current group roster fence (GetGroupFence success
// body, and FailedPrecondition detail on fence mismatch). UserIDs is
// never nil — an empty answer is an empty slice.
//
// CurrentDeviceHash is the 32-byte DeviceSetHash of current
// group_devices IDs, computed on GMS read. An empty device set is
// still 32 bytes (sha256 of empty input), not a stored counter.
type RosterFence struct {
	CurrentEpoch           int32
	CurrentParticipantHash []byte
	UserIDs                []string
	CurrentDeviceHash      []byte
}

// GroupDevice is one registered device in a group (GetGroupDevices).
type GroupDevice struct {
	UserID   string
	DeviceID string
}

// GetGroupDevicesResult is the domain output of GetGroupDevices.
// Devices is never nil — an empty answer is an empty slice.
type GetGroupDevicesResult struct {
	Devices           []GroupDevice
	CurrentDeviceHash []byte
}
