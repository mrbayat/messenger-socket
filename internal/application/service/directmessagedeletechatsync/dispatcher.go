// Package directmessagedeletechatsync is the application-layer
// implementation of
// directmessage.DirectMessageDeleteChatSyncDispatcher. It fans a
// "delete this direct chat" operation out to the originating user's
// COMPANION devices — every device the same user has connected
// EXCEPT the one that submitted the request — so a chat-delete on
// one device shows up instantly on the user's other devices.
//
// Routing: one emit per Ciphertexts[i], targeting
// user:room:{userId}:device:{deviceId} via the standard room
// builder. Each device receives its own ciphertext; the originating
// device is excluded.
//
// Pure socket-side fanout — no DB writes, no Kafka, no outbox. The
// REST chat-delete endpoint (owned elsewhere) performs the durable
// state change; this dispatcher only synchronises the realtime UI
// across the user's devices.
//
// Onion: depends on the application Emitter port and the domain
// room builder (room.UserDevice — package-level domain function,
// not injected). No infrastructure imports.
//
// Structural sibling of directmessageclearsync.Service — same
// fan-out mechanics; only the event name and payload struct differ.
// Distinct from directmessagedeleteformesync (which deletes
// specific messages and has chatId + per-message wrapping).
package directmessagedeletechatsync

import (
	"context"
	"fmt"
	"os"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/chat/room"
	"socket-gateway-service/internal/domain/event"
)

// Service implements
// directmessage.DirectMessageDeleteChatSyncDispatcher.
type Service struct {
	emit port.Emitter
}

// NewService wires the dispatcher from its single dependency. The
// room builder lives in domain (room.UserDevice) and is imported
// directly — same convention as the sibling dispatchers.
func NewService(emit port.Emitter) *Service {
	return &Service{emit: emit}
}

// Dispatch fans the chat-delete sync out to the user's companion
// devices. Mirrors the clear-sync sibling's pattern:
//
//   - Base payload built ONCE outside the loop with SenderDeviceID
//     populated from in.OriginatingDeviceID (same value as
//     session.DeviceID; named for its role inside the dispatcher).
//     Each iteration COPIES the base and overrides only Ciphertext.
//   - One emit per device — per-device ciphertexts.
//   - Per-device failure isolation: emit error logs + continues.
//   - OriginatingDeviceID exclusion: the submitting device already
//     applied the chat-delete locally; echoing it back would be a
//     no-op duplicate.
//
// Sequential N single-room emits (no errgroup, no goroutines):
// bounded by MaxDeleteChatSyncCiphertextsPerEvent (6); each emit is
// sub-millisecond. Established pattern across all companion-fanout
// dispatchers.
//
// Returns nil in the steady state — best-effort contract.
//
// TODO(persist-offline-sync): persist the per-device ciphertext for
// devices offline at fanout time, so they can apply the chat-delete
// on reconnect via the undelivered:event:list flow. Shared offline-
// queue path with the sibling sync events (clear-sync,
// delete-for-me, delete-for-everyone).
//
// TODO(undelivered-event-replay): integrate with the existing
// undelivered:event:list placeholder so offline devices receive
// queued chat-delete ciphertexts alongside any other queued events.
func (s *Service) Dispatch(ctx context.Context, in directmessage.DeleteChatSyncDispatchInput) error {
	if len(in.Ciphertexts) == 0 {
		return nil
	}

	base := directmessage.DirectMessageChatDeletedEvent{
		// SenderDeviceID identifies WHICH of the user's devices
		// originated the chat-delete. Reuses in.OriginatingDeviceID
		// (same value as session.DeviceID) — role-named inside the
		// dispatcher, wire-named on the payload. Set ONCE on base;
		// every per-device struct-copy inherits it for free.
		SenderDeviceID: in.OriginatingDeviceID,
		// Ciphertext is set per-device below.
	}

	for _, item := range in.Ciphertexts {
		if in.OriginatingDeviceID != "" && item.DeviceID == in.OriginatingDeviceID {
			// The submitting device already applied the chat-delete
			// locally — don't echo it back.
			continue
		}
		if item.DeviceID == "" || item.Ciphertext == "" {
			// Validation upstream should reject these; defensive
			// skip rather than building an "" room or emitting an
			// empty ciphertext.
			continue
		}

		// Struct copy — each iteration gets an independent payload.
		payload := base
		payload.Ciphertext = item.Ciphertext

		target := room.UserDevice(in.UserID, item.DeviceID)

		if err := s.emit.EmitToRooms(
			ctx,
			[]string{target},
			response.Success(event.DirectMessageChatDeleted, payload),
		); err != nil {
			// TODO(observability): log + metric the per-device emit
			// failure with userId + deviceId. Continue iterating so
			// other companion devices still receive the sync.
			// NOTE: NEVER log the ciphertext.
			fmt.Fprintf(os.Stderr,
				"direct-message-delete-chat-sync: emit failed: user=%s device=%s err=%v\n",
				in.UserID, item.DeviceID, err,
			)
			continue
		}
	}

	return nil
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.DirectMessageDeleteChatSyncDispatcher = (*Service)(nil)
