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
// by UserID; their newly-visible contacts are listed in NewContacts.
type UserContactsUpdatedData struct {
	UserID      string        `json:"userId"`
	NewContacts []ContactData `json:"newContacts"`
}

// UserSyncContactsOutbound is the outbound socket-side payload data
// pushed to the user's personal room on the user:sync:contacts
// event. Contacts is the unchanged slice from the Kafka payload —
// no per-contact transformation, intentional pass-through.
type UserSyncContactsOutbound struct {
	Contacts []ContactData `json:"contacts"`
}
