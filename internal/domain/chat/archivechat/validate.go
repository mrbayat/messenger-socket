package archivechat

import "socket-gateway-service/internal/domain/validate"

// Validate checks the per-device ciphertext list. Pure; the error text
// is server-side only.
func (p ArchiveChatSyncPayload) Validate() error {
	return validate.DeviceCiphertexts("payload", len(p), MinArchiveChatSyncCiphertextsPerEvent, MaxArchiveChatSyncCiphertextsPerEvent,
		func(i int) (string, string) { return p[i].DeviceID, p[i].Ciphertext })
}
