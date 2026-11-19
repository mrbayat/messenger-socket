package messaging

import (
	"errors"
	"strings"
)

// NormalizeSingleDeviceLogout trims userId/deviceId and returns a
// one-element devices slice for LogoutFanOut. Used by
// ActionUserDeviceRemoved on TopicSignalKeysEvents.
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
