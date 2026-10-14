package syncdevicebootstrapaccepted

// acceptedPayload is the inbound wire shape. All fields are required.
//
// ChatsCount is the total number of chats currently available on the
// mobile client at accept time. It is a *int so a MISSING key (or an
// explicit null) is distinguishable from a legitimate 0 — both nil and a
// negative value are rejected by handle. A non-integer JSON number (e.g.
// 1.5) fails to unmarshal into *int and is rejected at decode.
type acceptedPayload struct {
	SessionID      string `json:"sessionId"`
	TargetDeviceID string `json:"targetDeviceId"`
	ChatsCount     *int   `json:"chatsCount"`
}

// startTransferData is the data block of the
// sync:device:bootstrap:start_transfer frame (rides inside the standard
// {event, status, data} envelope).
//
// TotalBatches is the session's persisted ceil(chatsCount / batchSize) —
// how many transfer batches the primary device should expect. ChatsBatchSize
// echoes the env-configured CHATS_BATCH_SIZE so the client splits chats into
// the same batches the server counted. Both are added alongside the existing
// fields; nothing pre-existing is removed.
type startTransferData struct {
	SessionID      string         `json:"sessionId"`
	TargetDeviceID string         `json:"targetDeviceId"`
	Status         string         `json:"status"`
	NextBatchIndex int            `json:"nextBatchIndex"`
	TotalBatches   int            `json:"totalBatches"`
	ChatsBatchSize int            `json:"chatsBatchSize"`
	Scope          bootstrapScope `json:"scope"`
}

// acceptedNotifyData is the data block of the
// sync:device:bootstrap:accepted frame sent to the requesting web
// device after the primary accepts.
type acceptedNotifyData struct {
	SessionID         string  `json:"sessionId"`
	PrimaryDeviceID   string  `json:"primaryDeviceId"`
	NextBatchIndex    int     `json:"nextBatchIndex"`
	TotalBatches      int     `json:"totalBatches"`
	EstimatedDuration float64 `json:"estimatedDuration"`
}

// EstimatedSecondsPerBatch is the env-sourced seconds-per-batch
// multiplier used to compute estimatedDuration. A distinct type so
// Wire injects the configured value unambiguously.
type EstimatedSecondsPerBatch float64

// EstimatedDurationMax is the env-sourced upper bound (seconds) for
// estimatedDuration. A distinct type so Wire injects it unambiguously.
type EstimatedDurationMax float64

// bootstrapScope describes the sync scope advertised to the primary
// device: a fixed mode and an env-configured last-message count.
type bootstrapScope struct {
	Mode             string `json:"mode"`
	LastMessageCount int    `json:"lastMessageCount"`
}
