// Package presence holds the gateway's domain types for the
// user-presence service. These types are the contract that the
// application layer consumes; the infrastructure adapter translates
// between them and the protobuf-generated types.
//
// The package must remain free of grpc / protobuf imports so the
// domain stays pure Go and a future transport swap (HTTP, NATS) does
// not ripple here.
package presence

// DeviceOnlineRequest is the input for marking a device as online.
type DeviceOnlineRequest struct {
	UserID        string
	DeviceID      string
	DeviceType    string // e.g. "mobile", "web", "desktop"
	Platform      string // e.g. "ios", "android", "web"
	ConnectedAtMS int64
}

// DeviceOnlineResponse is the output of DeviceOnline.
type DeviceOnlineResponse struct {
	Success bool
}

// DeviceHeartbeatRequest is the input for refreshing a device's
// last-seen timestamp. SessionID identifies the per-connection session
// the heartbeat originated from (a single device can hold multiple
// concurrent sessions over its lifetime).
type DeviceHeartbeatRequest struct {
	UserID      string
	DeviceID    string
	SessionID   string
	TimestampMS int64
}

// DeviceHeartbeatResponse is the output of DeviceHeartbeat.
type DeviceHeartbeatResponse struct {
	Success bool
}

// DeviceOfflineRequest is the input for marking a device as offline.
type DeviceOfflineRequest struct {
	UserID   string
	DeviceID string
}

// DeviceOfflineResponse is the output of DeviceOffline.
type DeviceOfflineResponse struct {
	Success bool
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
