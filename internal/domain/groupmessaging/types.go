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
// GMS always persists the row as body (message_type=1); type is not
// on the RPC request.
type SendRequest struct {
	GroupID                   string
	ClientMessageID           string
	Epoch                     int32
	ParticipantMobileRevision string
	ParticipantWebRevision    string
	Ciphertext                []byte
	Distributions             []DeviceEnvelope
	SenderUserID              string
	SenderDeviceID            string
}

// SendResponse is the domain output of SendGroupMessage.
// UserIDs is the active GMS roster that accepted the write
// (canonical sort). Empty on an idempotent replay. Never nil.
type SendResponse struct {
	MessageID string
	SentAtMs  int64
	Epoch     int32
	UserIDs   []string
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
	GroupID                   string
	Epoch                     int32
	ParticipantMobileRevision string
	ParticipantWebRevision    string
	Distributions             []DeviceEnvelope
	SenderUserID              string
	SenderDeviceID            string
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
// otherwise MessageID is empty and SentAtMs / Epoch are 0.
type DeleteItem struct {
	TargetMessageID string
	MessageID       string
	SentAtMs        int64
	Epoch           int32
	Error           string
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
	GroupID                   string
	TargetMessageID           string
	ClientMessageID           string
	Epoch                     int32
	ParticipantMobileRevision string
	ParticipantWebRevision    string
	Ciphertext                []byte
	Distributions             []DeviceEnvelope
	SenderUserID              string
	SenderDeviceID            string
}

// EditResponse is the domain output of EditGroupMessage.
// UserIDs is the active GMS roster that accepted the write
// (canonical sort). Empty on an idempotent replay. Never nil.
type EditResponse struct {
	MessageID       string
	SentAtMs        int64
	Epoch           int32
	TargetMessageID string
	UserIDs         []string
}

// RosterFence is the current group roster fence (GetGroupFence success
// body, and FailedPrecondition detail on fence mismatch). UserIDs is
// never nil — an empty answer is an empty slice.
type RosterFence struct {
	CurrentEpoch                     int32
	CurrentParticipantMobileRevision string
	UserIDs                          []string
	CurrentParticipantWebRevision    string
}

// GroupDevice is one registered device in a group (GetGroupDevices).
type GroupDevice struct {
	UserID   string
	DeviceID string
}

// GetGroupDevicesResult is the domain output of GetGroupDevices.
// Devices is never nil — an empty answer is an empty slice.
type GetGroupDevicesResult struct {
	Devices                       []GroupDevice
	CurrentParticipantWebRevision string
}

// SyncGroupCursor identifies one group and its exclusive lower-bound
// cursor (empty = start from the user's allowed floor) for SyncGroups.
type SyncGroupCursor struct {
	GroupID        string
	LastMessageID  string
	HistoryVersion int64
	Epoch          int32
}

// SyncRequest is the domain input for SyncGroups. UserID and DeviceID
// come from the socket session; Groups is validated and deduplicated.
type SyncRequest struct {
	UserID   string
	DeviceID string
	Groups   []SyncGroupCursor
}

// SyncMessageItem is one raw timeline record streamed by SyncGroups.
// Ciphertext is raw bytes (not base64). TargetMessageID is empty on
// body/status rows. SystemPayload is the GMS string (plaintext JSON)
// for message_type=4 system rows; empty for client rows. Socket wire
// parses it into a nested object via ToSyncBatchData.
type SyncMessageItem struct {
	MessageID       string
	SentAtMs        int64
	MessageType     int32
	SenderUserID    string
	SenderDeviceID  string
	Epoch           int32
	Ciphertext      []byte
	TargetMessageID string
	SystemPayload   string
}

// SyncBatch is one streamed batch of records for a single group.
// NextCursor is forwarded verbatim from GMS.
type SyncBatch struct {
	GroupID    string
	Items      []SyncMessageItem
	NextCursor string
}

// SyncStarted is the per-group stream prelude from GMS before batches.
type SyncStarted struct {
	GroupID        string
	HistoryVersion int64
	ResyncRequired bool
	StartCursor    string
}

// SyncSenderKeys is a streamed SKDM distribution for one group during
// SyncGroups (same shape as GetSenderKeys hits, scoped to one group).
type SyncSenderKeys struct {
	GroupID string
	Keys    []SenderKeyRecord
}

// SyncGroupStatus is the per-group terminal outcome streamed by GMS
// and aggregated into group:sync:done. All fields are forwarded verbatim
// from GMS.
type SyncGroupStatus struct {
	GroupID        string
	Status         string
	HasMore        bool
	NextCursor     string
	ResyncRequired bool
	HistoryVersion int64
}

// SyncSenderReceiptsRequest is the domain input for SyncSenderReceiptStatuses.
// Page size is owned by GMS config (group.sync_receipt_page_size), not the request.
type SyncSenderReceiptsRequest struct {
	UserID string
	Groups []ReceiptSyncCursor
}

// ReceiptSyncCursor is one group watermark for sender receipt pull.
type ReceiptSyncCursor struct {
	GroupID        string
	UpdatedAfterMs int64
}

// SyncSenderReceiptsResponse is the domain output for SyncSenderReceiptStatuses.
type SyncSenderReceiptsResponse struct {
	Items       []SenderReceiptStatusItem
	NextCursors []ReceiptSyncCursor
	HasMore     bool
}

// SenderReceiptStatusItem is one aggregate receipt tick for the sender.
type SenderReceiptStatusItem struct {
	GroupID                string
	MessageID              string
	Status                 uint32
	ExpectedRecipientCount int32
	UpdatedAtMs            int64
}
