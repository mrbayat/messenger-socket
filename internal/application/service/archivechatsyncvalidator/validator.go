// Package archivechatsyncvalidator validates the inbound
// ARCHIVE_CHAT_SYNC payload. Pure function — no I/O, no context.
// Structural twin of pinchatsyncvalidator: composes per-field
// violations with errors.Join and surfaces them as ONE error
// value the caller branches on as nil / non-nil.
//
// The returned error is for server-side observability only; the
// client receives the categorical BAD_REQUEST via
// SocketErrorResponder.
//
// Field-path naming: the payload is a top-level array (no
// wrapping object), so per-item paths are "[N].field". Top-level
// violations use "payload" as the field name since there is no
// chatId / outer field to point at.
package archivechatsyncvalidator

import (
	"errors"
	"fmt"

	"socket-gateway-service/internal/domain/chat/archivechat"
	domainciphertext "socket-gateway-service/internal/domain/ciphertext"
	domainuuid "socket-gateway-service/internal/domain/uuid"
)

// Service is the canonical ArchiveChatSyncValidator implementation.
// Stateless once constructed; safe for concurrent use across
// goroutines.
type Service struct{}

// NewService wires the validator. No dependencies.
func NewService() *Service { return &Service{} }

// Validate enforces the structural contract: payload count within
// [Min, Max], per-item deviceId (UUIDv7) and ciphertext (base64).
//
// When the payload is empty, structural per-item checks are
// skipped (nothing to iterate). When the payload exceeds the cap,
// the over-cap violation is recorded AND the loop still iterates
// so structural issues surface alongside the count error.
func (s *Service) Validate(p archivechat.ArchiveChatSyncPayload) error {
	var errs []error

	if len(p) < archivechat.MinArchiveChatSyncCiphertextsPerEvent {
		errs = append(errs, errors.New("payload: required and must be a non-empty array"))
		return errors.Join(errs...)
	}

	if len(p) > archivechat.MaxArchiveChatSyncCiphertextsPerEvent {
		errs = append(errs, fmt.Errorf("payload: count exceeds maximum of %d", archivechat.MaxArchiveChatSyncCiphertextsPerEvent))
	}

	for i, item := range p {
		if item.DeviceID == "" {
			errs = append(errs, fmt.Errorf("[%d].deviceId: required", i))
		} else if !domainuuid.IsValidV7(item.DeviceID) {
			errs = append(errs, fmt.Errorf("[%d].deviceId: must be a valid uuidv7 (got %q)", i, item.DeviceID))
		}
		if err := domainciphertext.Validate(item.Ciphertext); err != nil {
			errs = append(errs, fmt.Errorf("[%d].ciphertext: %s", i, err.Error()))
		}
	}

	return errors.Join(errs...)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ archivechat.ArchiveChatSyncValidator = (*Service)(nil)
