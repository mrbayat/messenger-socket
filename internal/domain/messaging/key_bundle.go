package messaging

// LowOPKEventData is the data block of a key_bundle.opk.low Kafka
// envelope produced by the signal-keys-service: "this device's
// one-time-prekey inventory is low; please replenish."
//
// Minimal by design — UserID + DeviceID is everything the gateway
// needs to route the ephemeral socket nudge. No remaining-count
// (the producer doesn't send one; this phase is a trigger, not a
// data transfer); if a future phase wants the count, add a field
// here AND coordinate with the producer.
type LowOPKEventData struct {
	UserID   string `json:"userId"`
	DeviceID string `json:"deviceId"`
}
