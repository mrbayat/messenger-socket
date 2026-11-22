package messaging

// UserAccountSettingsData is the data block of
// ActionUserDisplayNameUpdated / ActionUserBioUpdated on
// TopicUserAccountEvents. JSON tags use camelCase to match the
// producer contract bit-for-bit.
//
// UserID is the account that changed. DeviceID is the device that
// performed the update — excluded when fanning out user:update:profile
// to the owner's other devices.
type UserAccountSettingsData struct {
	UserID   string `json:"userId"`
	DeviceID string `json:"deviceId"`
}
