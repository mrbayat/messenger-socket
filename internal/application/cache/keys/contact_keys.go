package keys

// Contact-graph cache keys. Both keys hold a Redis SET of user ids;
// the upstream service that owns the contact graph populates them.
// The gateway only reads.
//
// Format:
//
//	contacts:outgoing:{userID}
//	contacts:incoming:{userID}
const contactsPrefix = "contacts:"

// ContactsOutgoing is the set of users that {userID} has added as a
// contact (the user's outgoing direction).
func ContactsOutgoing(userID string) string {
	return contactsPrefix + userID + ":outgoing"
}

// ContactsIncoming is the set of users that have added {userID} as a
// contact (the user's incoming direction).
func ContactsIncoming(userID string) string {
	return contactsPrefix + userID + ":incoming"
}
