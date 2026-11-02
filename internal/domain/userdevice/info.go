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
// HASH metadata is DeviceID plus the fields below. Location is
// nullable in the HASH JSON. LastActivity is NOT in the HASH —
// GET_MY_FULL_DEVICES fills it from presence:last_activity:{deviceId}
// (current Unix-millis when the key is missing).

// DeviceLocation is the optional geo snapshot on a registered device.
// A missing or explicit-null HASH `location` stays nil on the wire.
type DeviceLocation struct {
	Country   string `json:"country"`
	City      string `json:"city"`
	IPAddress string `json:"ipAddress"`
}

// REMOVED: the prior `deviceType` field is gone. If a future
// requirement re-introduces it, add the field back here AND in
// the staging-struct parse inside userdevicequery.fetchDevices —
// the producer must also write it into the HASH value for any
// new consumer to read.
type UserDeviceInfo struct {
	DeviceID         string          `json:"deviceId"`
	DisplayName      string          `json:"displayName,omitempty"`
	Platform         string          `json:"platform"`
	OS               string          `json:"os"`
	OSVersion        string          `json:"osVersion"`
	ScreenResolution string          `json:"screenResolution"`
	AppVersion       string          `json:"appVersion"`
	Location         *DeviceLocation `json:"location"`
	LastActivity     *int64          `json:"lastActivity"`
}
