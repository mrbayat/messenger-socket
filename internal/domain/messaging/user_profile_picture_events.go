package messaging

// ProfilePictureEventData is the inbound `data` block carried inside
// the KafkaEnvelope on TopicUserProfilePictureEvents. Both action
// variants (profile_picture.uploaded and profile_picture.deleted)
// share this shape; what happened is discriminated by the envelope's
// Action field.
//
// Producer contract (file-manager-service, outbox-published):
//
//	profile_picture.uploaded → {userId, fileId, bucket, storageKey, size}
//	profile_picture.deleted  → {userId, fileId}
//
// Only userId and fileId are mapped here. bucket/storageKey are
// storage-internal (object keys must never reach gateway logs) and
// size has no gateway use; json.Unmarshal drops them, so additive
// producer fields never require a change on this side.
//
// On the wire the fields are lowerCamelCase, matching the producer's
// contract.
type ProfilePictureEventData struct {
	UserID string `json:"userId"`

	// FileID identifies the avatar object in file-manager. Carried for
	// log correlation only; it is empty on legacy events (the previous
	// producer sent only userId), so consumers must not require it.
	FileID string `json:"fileId"`
}
