package messaging

// LowOPKEventData is the data block of ActionKeyBundleOPKLow on
// TopicSignalKeysEvents: "this device's one-time-prekey inventory
// is low; please replenish."
//
// Minimal by design — UserID + DeviceID is everything the gateway
// needs to route the ephemeral DEVICE_OPK_LOW socket nudge. No
// remaining-count (the producer does not send one).
type LowOPKEventData struct {
	UserID   string `json:"userId"`
	DeviceID string `json:"deviceId"`
}
