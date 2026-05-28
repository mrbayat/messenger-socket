package messaging

// UserDevicesChangedEventData is the data block of a
// user.devices.changed Kafka envelope produced by the signal-keys-
// service: "this user's registered device list changed; clients
// should refresh."
//
// Minimal by design — UserID is everything the gateway needs to
// route the broadcast to the user's UserPersonal room (every
// connected session of the user). Concrete device-list delta is
// intentionally NOT carried; the client refreshes by calling
// GET_MY_DEVICES (or similar) after receiving the nudge.
//
// Adding fields here is a coordinated cross-service change: the
// producer must also write them. Keep minimal until product
// genuinely needs the delta on the wire.
type UserDevicesChangedEventData struct {
	UserID string `json:"userId"`
}
