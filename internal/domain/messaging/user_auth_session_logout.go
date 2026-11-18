package messaging

import (
	"errors"
	"strings"
)

// UserAuthSessionLogoutRequestedData is the data block of a
// user-auth.events envelope with ActionUserSessionLogoutRequested
// (transactional outbox from user-auth-service): log this ONE
// device session of this user out NOW.
//
// FAN-OUT TARGET: one substrate SESSION_LOGOUT for DeviceID, then
// user:update:devices {userId} to presence subscribers — same
// LogoutFanOut as the legacy devices[] topic.
//
// Outbox metadata (aggregateType, eventVersion, …) is ignored by
// DecodeEnvelope into KafkaMetadata; unknown JSON fields are dropped.
type UserAuthSessionLogoutRequestedData struct {
	UserID   string `json:"userId"`
	DeviceID string `json:"deviceId"`
}

// NormalizeSingleDeviceLogout trims userId/deviceId and returns a
// one-element devices slice for LogoutFanOut.
func NormalizeSingleDeviceLogout(userID, deviceID string) (string, []string, error) {
	userID = strings.TrimSpace(userID)
	deviceID = strings.TrimSpace(deviceID)
	if userID == "" {
		return "", nil, errors.New("missing userId")
	}
	if deviceID == "" {
		return "", nil, errors.New("missing deviceId")
	}
	return userID, []string{deviceID}, nil
}
