// Package userdevice holds domain types describing a user's
// registered devices as cached by the signal-keys-service in the
// per-user device HASH (user:{userID}:devices, field=deviceID,
// value=metadata JSON).
//
// Pure Go — no infrastructure imports. Consumed by:
//
//   - userdevicequery.Service.GetUserDevices (HGETALL + parse).
//   - GET_MY_FULL_DEVICES admin-only handler (wire-shape payload).
//
// The DeviceID field is the HASH field name (NOT inside the stored
// value); the parsing code is responsible for merging the field
// name into the resulting struct.
package userdevice

// UserDeviceInfo is the full device metadata for ONE registered
// device of one user. JSON tags use lowerCamelCase to match the
// HASH value shape the signal-keys-service writes; DeviceID is also
// serialised so it appears on the wire (the field name in Redis is
// stripped at read time, then re-added to this struct).
//
// Field set is fixed at six entries per the cross-platform spec.
// Adding a field is a coordinated cross-service change: the
// producer must also write it into the HASH value.
//
// REMOVED: the prior `deviceType` field is gone. If a future
// requirement re-introduces it, add the field back here AND in
// the staging-struct parse inside userdevicequery.fetchDevices —
// the producer must also write it into the HASH value for any
// new consumer to read.
type UserDeviceInfo struct {
	DeviceID         string `json:"deviceId"`
	Platform         string `json:"platform"`
	OS               string `json:"os"`
	OSVersion        string `json:"osVersion"`
	ScreenResolution string `json:"screenResolution"`
	AppVersion       string `json:"appVersion"`
}
