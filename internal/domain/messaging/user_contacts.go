package messaging

// ContactData is one contact entry as it appears on the
// user-contacts-updated topic. JSON tags use camelCase to match the
// cross-platform producer contract bit-for-bit.
type ContactData struct {
	ContactUserID      string `json:"contactUserId"`
	DirectChatID       string `json:"directChatId"`
	ContactPhone       string `json:"contactPhone"`
	ContactDisplayName string `json:"contactDisplayName"`
}

// UserContactsUpdatedData is the Data payload of a Kafka envelope on
// the user-contacts-updated topic. The receiving user is identified
// by UserID; their newly-visible contacts are listed in NewContacts
// and removed ones in RemoveContacts. RemoveContacts and ChangeType
// are forwarded to the socket verbatim.
// DeviceID is the device that triggered the update — it already has
// the contacts, so it is excluded from the fan-out. Empty DeviceID
// fans out to every device of the user.
type UserContactsUpdatedData struct {
	UserID         string        `json:"userId"`
	DeviceID       string        `json:"deviceId"`
	NewContacts    []ContactData `json:"newContacts"`
	RemoveContacts []string      `json:"removeContacts"`
	ChangeType     string        `json:"changeType"`
}
