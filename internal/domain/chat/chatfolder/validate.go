package chatfolder

import "socket-gateway-service/internal/domain/validate"

// Validate checks the per-device ciphertext list. Pure; the error text
// is server-side only.
func (p ChatFolderSyncPayload) Validate() error {
	return validate.DeviceCiphertexts("payload", len(p), MinChatFolderSyncCiphertextsPerEvent, MaxChatFolderSyncCiphertextsPerEvent,
		func(i int) (string, string) { return p[i].DeviceID, p[i].Ciphertext })
}
