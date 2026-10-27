package chatlockstate

import "socket-gateway-service/internal/domain/validate"

// Validate checks the per-device ciphertext list. Pure; the error text
// is server-side only.
func (p ChatLockStatePayload) Validate() error {
	return validate.DeviceCiphertexts("payload", len(p), MinChatLockStateCiphertextsPerEvent, MaxChatLockStateCiphertextsPerEvent,
		func(i int) (string, string) { return p[i].DeviceID, p[i].Ciphertext })
}
