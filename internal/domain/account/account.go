// Package account holds the gateway's domain types for the
// user-account service. Pure Go — no protobuf, gRPC, or transport
// imports.
//
// Visibility (the small typed enum used by the privacy fields) lives in
// visibility.go alongside its IsKnown / IsVisible helpers.
package account

// UserPrivacySettings is the domain shape of a user's privacy settings.
type UserPrivacySettings struct {
	UserID                        string
	LastSeenVisibility            Visibility
	ProfilePhotoVisibility        Visibility
	StatusVisibility              Visibility
	ReadReceiptsEnabled           bool
	CallsVisibility               Visibility
	GroupsVisibility              Visibility
	TwoStepVerificationPINEnabled bool
}

// UserNotificationSettings is the domain shape of a user's notification
// settings.
type UserNotificationSettings struct {
	UserID                   string
	PushNotificationsEnabled bool
	SoundEnabled             bool
	VibrationEnabled         bool
	ShowPreview              bool
	MuteAllChats             bool
	MuteGroupChats           bool
	MutePrivateChats         bool
	DoNotDisturbMode         bool
}
