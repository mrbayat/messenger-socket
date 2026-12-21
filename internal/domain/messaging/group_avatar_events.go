package messaging

// GroupAvatarEventData is the inbound `data` block shared by both
// TopicGroupProfilePictureEvents variants (group_avatar.updated and
// group_avatar.deleted). Field names match the file-manager-service
// producer contract bit-for-bit.
//
// The producer's group_avatar.updated payload also carries bucket,
// storageKey and size for the resize pipeline; those are
// storage-internal and deliberately NOT mapped here, so MinIO object
// keys can never reach gateway logs or socket payloads. A group
// picture is identified by groupId + fileId.
type GroupAvatarEventData struct {
	GroupID string `json:"groupId"`
	FileID  string `json:"fileId"`
}
