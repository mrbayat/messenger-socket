package keys

// CallRoom builds the cache key holding a call's ephemeral signaling
// state. Format:
//
//	call:room:{callRoomID}
//
// Single source of truth for the key format — services and handlers
// reference this helper rather than hardcoding the prefix.
func CallRoom(callRoomID string) string {
	return "call:room:" + callRoomID
}

// CallMembers builds the cache key holding the SET of user IDs
// currently participating in a call. Format:
//
//	call:members:{callRoomID}
func CallMembers(callRoomID string) string {
	return "call:members:" + callRoomID
}
