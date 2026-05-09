package room

import "errors"

// Validation errors for the RoomJoiner adapter. Surfaced before any
// library call so a bad caller fails fast.
var (
	ErrEmptySocketID = errors.New("socketio room: empty socket id")
	ErrEmptyRoomName = errors.New("socketio room: empty room name")
)
