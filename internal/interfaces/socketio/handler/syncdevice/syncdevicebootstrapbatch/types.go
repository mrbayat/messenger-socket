package syncdevicebootstrapbatch

// batchPayload is the inbound wire shape.
//
// BatchIndex is a *int so a MISSING field (nil) is distinguishable from a
// legitimate 0 — the spec requires it present and non-negative.
//
// ClientState is optional E2EE client state (folder catalog, lock
// password, …). When present it is allowed only on batchIndex 1 and
// persists with the batch blob for web get:conversions.
type batchPayload struct {
	SessionID      string         `json:"sessionId"`
	TargetDeviceID string         `json:"targetDeviceId"`
	BatchIndex     *int           `json:"batchIndex"`
	Conversations  []conversation `json:"conversations"`
	ClientState    *clientState   `json:"clientState,omitempty"`
}

// clientState is optional encrypted user state seeded to a new web
// device on the first bootstrap batch. Each present field is opaque
// standard-base64 ciphertext; the gateway never decrypts.
//
// Extensible: add new ciphertext keys here later. Validation today
// requires at least one of Folders / LockState when the object is set.
type clientState struct {
	Folders   string `json:"folders,omitempty"`
	LockState string `json:"lockState,omitempty"`
}

// persistedBatchBlob is the Redis shape when clientState is present.
// Without clientState the batch key still stores a bare conversations
// array (legacy / common path). get:conversions accepts both.
type persistedBatchBlob struct {
	Conversations []conversation `json:"conversations"`
	ClientState   *clientState   `json:"clientState,omitempty"`
}

// conversation / batchMessage mirror the nested inbound payload shape.
// Conversations persist as an opaque JSON blob on the BootstrapBatch
// Redis key, so optional client fields ride along when sent.
//
// ReceiverDisplayName is optional (missing / empty OK; omitempty).
// FolderIds is optional (omit entirely OK). If present it must be a
// non-empty array of UUIDv7 folder ids (empty [] is rejected).
// ReceiverUnreadMessage is required (pointer so missing ≠ 0).
// 0 is valid; negatives are rejected.
type conversation struct {
	ConversationID        string         `json:"conversationId"`
	ReceiverUserID        string         `json:"receiverUserId"`
	ReceiverDisplayName   string         `json:"receiverDisplayName,omitempty"`
	FolderIds             []string       `json:"folderIds,omitempty"`
	ReceiverUnreadMessage *int           `json:"receiverUnreadMessage"`
	Messages              []batchMessage `json:"messages"`
}

// batchMessage is one E2E-ciphertext message. Pointer fields encode
// presence on the wire: IsOutgoing / Timestamp are *required* (a
// missing field decodes to nil and is rejected by validPayload), while
// ReplyToMessageID is *optional* — `omitempty` keeps it off the wire
// unless the message is a reply. MessageStatus is optional too (SENT /
// DELIVERED / READ when present). IsForward, CanSeen, and IsDeleted are
// optional booleans: omitted / false stays off the persisted blob
// (omitempty); explicit true is preserved.
type batchMessage struct {
	MessageID        string  `json:"messageId"`
	MessageType      string  `json:"messageType"`
	MessageStatus    string  `json:"messageStatus,omitempty"`
	ReplyToMessageID *string `json:"replyToMessageId,omitempty"`
	// IsForward is optional; omitted / false means not a forward.
	IsForward  bool   `json:"isForward,omitempty"`
	IsOutgoing *bool  `json:"isOutgoing"`
	Ciphertext string `json:"ciphertext"`
	Timestamp  *int64 `json:"timestamp"`
	// CanSeen is optional; omitted / false means canSeen is not set.
	CanSeen bool `json:"canSeen,omitempty"`
	// IsDeleted is optional; omitted / false means the message is not
	// marked deleted. Explicit true is preserved on the Redis blob.
	IsDeleted bool `json:"isDeleted,omitempty"`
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
