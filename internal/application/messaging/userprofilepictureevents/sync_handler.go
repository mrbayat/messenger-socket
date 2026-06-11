package userprofilepictureevents

import (
	"context"
	"sync"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	accountsvc "socket-gateway-service/internal/application/service/account"
	usercontactsvc "socket-gateway-service/internal/application/service/usercontact"
	useronlinedevicessvc "socket-gateway-service/internal/application/service/useronlinedevices"
	"socket-gateway-service/internal/domain/account"
	"socket-gateway-service/internal/domain/chat/room"
	"socket-gateway-service/internal/domain/contact"
	"socket-gateway-service/internal/domain/event"
	responsedomain "socket-gateway-service/internal/domain/response"
	"socket-gateway-service/pkg/logger"
)

// pictureStatus is the value carried in the outbound payload's
// profilePicture field. It is the ONLY thing that differs between the
// uploaded and deleted flows — the fan-out logic is identical, so it
// is implemented once (handle) and parameterized by this status.
type pictureStatus string

const (
	pictureUpdated pictureStatus = "updated"
	pictureDeleted pictureStatus = "deleted"
)

// profilePictureUpdate is the outbound socket payload for the
// user:update:profile:picture event. On the wire: lowerCamelCase,
// matching every other outbound contract. No existing struct carries
// exactly {userId, profilePicture}, so this minimal type is defined
// here rather than reusing a wider one.
type profilePictureUpdate struct {
	UserID         string `json:"userId"`
	ProfilePicture string `json:"profilePicture"`
}

// SyncHandler is the Phase 2 implementation of
// ProfilePictureEventHandler. It reacts to profile-picture changes
// with two independent pieces of work per event:
//
//   - Part A — notify the user's contacts, gated by the user's
//     ProfilePhotoVisibility privacy setting.
//   - Part B — sync the user's OWN other devices (always runs,
//     independent of privacy) when more than one device is online.
//
// Onion: depends only on application-layer service interfaces
// (UserAccountService, UserContactService, UserOnlineDevicesService)
// and the Emitter port, plus domain types/constants. No infrastructure
// (Kafka, Redis, socket transport) leaks in — the consumer Handler
// strips the wire envelope before calling the use-case.
//
// Stateless beyond its injected collaborators; safe to construct once
// and share across the consumer-group session.
type SyncHandler struct {
	account  accountsvc.UserAccountService
	contacts usercontactsvc.UserContactService
	devices  useronlinedevicessvc.UserOnlineDevicesService
	emit     port.Emitter
}

// NewSyncHandler wires the use-case from its collaborators. Returns
// *SyncHandler (not the interface) per the project's Wire convention;
// the interface binding is declared in the DI set.
func NewSyncHandler(
	account accountsvc.UserAccountService,
	contacts usercontactsvc.UserContactService,
	devices useronlinedevicessvc.UserOnlineDevicesService,
	emit port.Emitter,
) *SyncHandler {
	return &SyncHandler{account: account, contacts: contacts, devices: devices, emit: emit}
}

// Compile-time assertion that SyncHandler satisfies the inner
// use-case contract.
var _ ProfilePictureEventHandler = (*SyncHandler)(nil)

// OnUploaded handles a profile_picture.uploaded event as an "updated"
// profile picture.
func (h *SyncHandler) OnUploaded(ctx context.Context, evt ProfilePictureEvent) error {
	return h.handle(ctx, evt.UserID, pictureUpdated)
}

// OnDeleted handles a profile_picture.deleted event as a "deleted"
// profile picture.
func (h *SyncHandler) OnDeleted(ctx context.Context, evt ProfilePictureEvent) error {
	return h.handle(ctx, evt.UserID, pictureDeleted)
}

// handle is the shared, status-parameterized flow for both uploaded
// and deleted events.
//
// Part A (notifyContacts) and Part B (notifyOwnDevices) are
// independent and run concurrently. They are deliberately NOT joined
// with errgroup's cancel-on-first-error semantics: one leg failing
// must not abort the other (a failed device-count read should still
// let the contacts fan-out proceed, and vice versa). Each leg logs its
// own failure; socket fan-out is best-effort and non-transactional, so
// handle always returns nil and the consumer commits the offset.
func (h *SyncHandler) handle(ctx context.Context, userID string, status pictureStatus) error {
	var wg sync.WaitGroup
	wg.Add(2)

	// Part A — contacts fan-out (gated by privacy). Depends on the
	// privacy read resolving first; see notifyContacts.
	go func() {
		defer wg.Done()
		if err := h.notifyContacts(ctx, userID, status); err != nil {
			logger.Error("user.profile-picture.events: notify contacts failed",
				"userId", userID,
				"status", string(status),
				"err", err)
		}
	}()

	// Part B — own-device sync (always runs, no privacy dependency).
	// Starts immediately, in parallel with Part A.
	go func() {
		defer wg.Done()
		if err := h.notifyOwnDevices(ctx, userID, status); err != nil {
			logger.Error("user.profile-picture.events: notify own devices failed",
				"userId", userID,
				"status", string(status),
				"err", err)
		}
	}()

	wg.Wait()
	return nil
}

// notifyContacts implements Part A. It reads the user's
// ProfilePhotoVisibility and, only for everyone/contacts, fans the
// event out to the user's contacts' personal rooms:
//
//	everyone → all contacts (ContactTypeAll)
//	contacts → outgoing contacts only (ContactTypeOutgoing)
//	nobody / unknown / unset → skip entirely (no fetch, no emit)
func (h *SyncHandler) notifyContacts(ctx context.Context, userID string, status pictureStatus) error {
	privacy, err := h.account.GetUserPrivacySettings(ctx, userID)
	if err != nil {
		return err
	}

	var contactType contact.ContactType
	switch privacy.ProfilePhotoVisibility {
	case account.VisibilityEveryone:
		contactType = contact.ContactTypeAll
	case account.VisibilityContacts:
		contactType = contact.ContactTypeOutgoing
	default:
		// nobody (or any unknown/unset value) — no contact fan-out.
		return nil
	}

	contacts, err := h.contacts.GetContacts(ctx, userID, contactType)
	if err != nil {
		return err
	}
	if len(contacts) == 0 {
		// No contacts → no recipients. Not an error.
		return nil
	}

	// GetContacts returns the contact set as map[string]struct{} where
	// the KEY is the contact's user id. Pre-size to avoid allocator
	// churn on long contact lists.
	rooms := make([]string, 0, len(contacts))
	for contactUserID := range contacts {
		rooms = append(rooms, room.UserPersonal(contactUserID))
	}

	// Single batch broadcast — EmitToRooms marshals once and the
	// Socket.IO adapter unions the rooms into one publish.
	return h.emit.EmitToRooms(ctx, rooms, payloadFor(userID, status))
}

// notifyOwnDevices implements Part B. It counts the user's online
// devices and, when more than one is connected, emits the event to the
// user's OWN personal room so their other devices refresh the avatar.
// room.UserPersonal(userID) is the room every one of a user's sockets
// joins — the canonical multi-device-sync target.
//
// Runs for both update and delete and is independent of the privacy
// setting.
func (h *SyncHandler) notifyOwnDevices(ctx context.Context, userID string, status pictureStatus) error {
	count, err := h.devices.CountDevices(ctx, userID)
	if err != nil {
		return err
	}
	if count <= 1 {
		// 0 or 1 device → no OTHER device to sync.
		return nil
	}
	return h.emit.EmitToRooms(ctx, []string{room.UserPersonal(userID)}, payloadFor(userID, status))
}

// payloadFor builds the shared user:update:profile:picture response
// payload. Both Part A and Part B emit the identical frame; the only
// per-event variation is the status string.
func payloadFor(userID string, status pictureStatus) responsedomain.ResponsePayload[profilePictureUpdate] {
	return response.Success(event.UserUpdateProfilePicture, profilePictureUpdate{
		UserID:         userID,
		ProfilePicture: string(status),
	})
}
