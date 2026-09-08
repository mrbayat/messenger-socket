package messaging

// UserDevicesChangedEventData is the data block of a
// user.devices.changed Kafka envelope produced by the signal-keys-
// service: "this user's registered device list changed; clients
// should refresh."
//
// Minimal by design — UserID is everything the gateway needs to
// route to the owner's sessions and to presence subscribers of
// that user. The same userId is forwarded on the socket
// user:update:devices payload so a subscriber knows whose devices
// changed. Concrete device-list delta is intentionally NOT
// carried; the client refreshes by calling GET_MY_DEVICES /
// GET_USER_DEVICES (or similar) after receiving the nudge.
//
// Adding fields here is a coordinated cross-service change: the
// producer must also write them. Keep minimal until product
// genuinely needs the delta on the wire.
type UserDevicesChangedEventData struct {
	UserID string `json:"userId"`
}
