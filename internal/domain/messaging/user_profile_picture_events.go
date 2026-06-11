package messaging

// ProfilePictureEventData is the inbound `data` block carried inside
// the KafkaEnvelope on TopicUserProfilePictureEvents. Both action
// variants (profile_picture.uploaded and profile_picture.deleted)
// share this single shape — only the userId is conveyed; what
// happened is discriminated by the envelope's Action field.
//
// On the wire the field is lowerCamelCase `userId`, matching the
// producer's contract.
type ProfilePictureEventData struct {
	UserID string `json:"userId"`
}
