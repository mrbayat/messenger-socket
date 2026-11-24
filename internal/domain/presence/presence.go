// Package presence holds the gateway's domain types for the
// user-presence service. These types are the contract that the
// application layer consumes; the infrastructure adapter translates
// between them and the protobuf-generated types (for remaining gRPC
// methods) or JSON (for NATS presence subjects).
//
// The package must remain free of grpc / protobuf / nats imports so the
// domain stays pure Go.
package presence

// DeviceOnline is the NATS payload published on
// NATS_SUBJECT_DEVICE_ONLINE when a device completes IDENTIFY.
// JSON tags use lowerCamelCase to match the cross-service contract.
type DeviceOnline struct {
	UserID   string `json:"userId"`
	DeviceID string `json:"deviceId"`
	Platform string `json:"platform"`
}

// DeviceHeartbeat is the NATS payload published on
// NATS_SUBJECT_DEVICE_HEARTBEAT so the presence service can refresh a
// device's last-seen timestamp. JSON tags use lowerCamelCase to match
// the cross-service contract.
type DeviceHeartbeat struct {
	UserID   string `json:"userId"`
	DeviceID string `json:"deviceId"`
	Platform string `json:"platform"`
}

// DeviceOffline is the NATS payload published on
// NATS_SUBJECT_DEVICE_OFFLINE when a socket disconnects.
// JSON tags use lowerCamelCase to match the cross-service contract.
type DeviceOffline struct {
	UserID   string `json:"userId"`
	DeviceID string `json:"deviceId"`
	Platform string `json:"platform"`
}

// IsUserOnlineRequest is the input for the online-state query.
type IsUserOnlineRequest struct {
	UserID string
}

// IsUserOnlineResponse reports the user's aggregate online state plus
// the device count for richer UI hints. LastSeenAt is a Unix timestamp
// in milliseconds — 0 if the upstream service has no recorded last
// seen for this user (proto3 zero default).
type IsUserOnlineResponse struct {
	Online      bool
	DeviceCount int32
	LastSeenAt  int64
}
