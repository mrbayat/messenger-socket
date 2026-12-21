package userprofilepictureevents

// pictureStatus is the value carried in the outbound payload's
// profilePicture field. It is the ONLY thing that differs between the
// uploaded and deleted flows — the fan-out logic is identical, so it
// is implemented once (SyncHandler.handle) and parameterized by this
// status.
type pictureStatus string

const (
	pictureUpdated pictureStatus = "updated"
	pictureDeleted pictureStatus = "deleted"
)

// profilePictureUpdate is the outbound socket payload for the
// user:update:profile:picture event. On the wire: lowerCamelCase,
// matching every other outbound contract. No existing struct carries
// exactly {userId, profilePicture}, so this minimal type is defined
// here rather than reusing a wider one.
type profilePictureUpdate struct {
	UserID         string `json:"userId"`
	ProfilePicture string `json:"profilePicture"`
}
