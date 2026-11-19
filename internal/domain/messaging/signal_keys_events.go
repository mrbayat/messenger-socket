package messaging

// Signal-keys-service transactional outbox actions on
// TopicSignalKeysEvents. Values match the producer contract
// bit-for-bit (see signal-keys Kafka consumer guide).
const (
	ActionUserDeviceAdded   = "user.device.added"
	ActionUserDeviceRemoved = "user.device.removed"
	ActionUserDeleted       = "user.deleted"
	ActionKeyBundleOPKLow   = "key_bundle.opk.low"
)

// UserDeviceAddedData is data for ActionUserDeviceAdded.
type UserDeviceAddedData struct {
	UserID   string `json:"userId"`
	DeviceID string `json:"deviceId"`
	Primary  bool   `json:"primary"`
}

// UserDeviceRemovedData is data for ActionUserDeviceRemoved
// (web-device logout). Same shape as a single-device session logout.
type UserDeviceRemovedData struct {
	UserID   string `json:"userId"`
	DeviceID string `json:"deviceId"`
}

// UserDeletedData is data for ActionUserDeleted. DeviceIDs lists
// devices that existed at delete time and may be empty.
type UserDeletedData struct {
	UserID    string   `json:"userId"`
	DeviceIDs []string `json:"deviceIds"`
}
