// Package devicesync holds pure domain types for the gateway's outbound
// DeviceSyncClient (device-sync-service). No infrastructure imports.
package devicesync

type BatchOutcome string

const (
	BatchOutcomeUnspecified BatchOutcome = "unspecified"
	BatchOutcomeApplied     BatchOutcome = "applied"
	BatchOutcomeDuplicate   BatchOutcome = "duplicate"
)

type Scope struct {
	Mode             string
	LastMessageCount int32
}

type Session struct {
	SessionID          string
	DeviceID           string
	UserID             string
	PrimaryDeviceID    string
	Status             string
	PrimaryStatus      string
	NextBatchIndex     int32
	ChatsCount         int32
	TotalBatches       int32
	ChatsBatchSize     int32
	LastDeliveredBatch int32
	CreatedAtMs        int64
	UpdatedAtMs        int64
}

type RequestBootstrapRequest struct {
	UserID   string
	DeviceID string
	IsMobile bool
}

type RequestBootstrapResponse struct {
	Session                 Session
	BootstrapTimeoutSeconds int32
	Scope                   Scope
	TimestampMs             int64
}

type AcceptBootstrapRequest struct {
	SessionID      string
	TargetDeviceID string
	CallerDeviceID string
	ChatsCount     int32
}

type AcceptBootstrapResponse struct {
	Session                  Session
	Scope                    Scope
	EstimatedDurationSeconds float64
}

type AppendBatchRequest struct {
	SessionID      string
	TargetDeviceID string
	CallerDeviceID string
	BatchIndex     int32
	Conversations  []byte
	ClientState    []byte
}

type AppendBatchResponse struct {
	Session     Session
	Outcome     BatchOutcome
	BatchIndex  int32
	IsLastBatch bool
}

type GetConversationsRequest struct {
	SessionID      string
	CallerUserID   string
	CallerDeviceID string
	BatchIndex     int32
	IsMobile       bool
}

type GetConversationsResponse struct {
	SessionID     string
	BatchIndex    int32
	Conversations []byte
	ClientState   []byte
}

type CompleteBootstrapRequest struct {
	SessionID      string
	CallerUserID   string
	CallerDeviceID string
	IsMobile       bool
}

type CompleteBootstrapResponse struct {
	Session          Session
	AlreadyCompleted bool
}

type GetSessionInfoRequest struct {
	DeviceID       string
	CallerUserID   string
	CallerDeviceID string
	IsMobile       bool
}

type GetSessionInfoResponse struct {
	Session Session
}
