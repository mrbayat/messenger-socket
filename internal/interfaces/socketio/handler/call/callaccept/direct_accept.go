package callaccept

import "socket-gateway-service/internal/domain/call"

// directAcceptGate is the Direct-call single-device accept decision
// derived from ListCallMembers(excludeDeviceID = CallerDeviceID).
type directAcceptGate int

const (
	// directAcceptFirst: no receiver device is in call:members yet.
	directAcceptFirst directAcceptGate = iota
	// directAcceptSameDevice: this session's device already accepted.
	directAcceptSameDevice
	// directAcceptOtherDevice: a different receiver device already accepted.
	directAcceptOtherDevice
)

// classifyDirectAccept inspects receiver-side members (caller device
// already excluded by ListCallMembers; skipped again here as defense).
// Same-device wins if this device is in the list even when another
// receiver device is also present.
func classifyDirectAccept(members []call.CallMember, sessionDeviceID, callerDeviceID string) directAcceptGate {
	var sawOther bool
	for _, m := range members {
		if m.DeviceID == "" || m.DeviceID == callerDeviceID {
			continue
		}
		if m.DeviceID == sessionDeviceID {
			return directAcceptSameDevice
		}
		sawOther = true
	}
	if sawOther {
		return directAcceptOtherDevice
	}
	return directAcceptFirst
}
