package call

import "errors"

// ErrCallNotFound is returned by CallStateStore.RequireCall when no
// call-room state exists at call:room:{callRoomId} (never created,
// expired, or deleted). Callers branch on it with errors.Is to emit
// the categorical CALL_NOTFOUND response.
var ErrCallNotFound = errors.New("call: call room not found")

// ErrNotCallMember is returned by CallStateStore.RequireCallMember when
// the call room exists but the device is not recorded in the
// call:members:{callRoomId} Hash. Callers branch on it with errors.Is.
var ErrNotCallMember = errors.New("call: device is not a call member")
