// Package directmessageclearsync is the application-layer
// implementation of directmessage.DirectMessageClearSyncDispatcher.
// It fans a "clear chat" operation out to the originating user's
// COMPANION devices — every device the same user has connected
// EXCEPT the one that submitted the request — so a clear on one
// device shows up instantly on the user's other devices.
//
// Routing: one emit per Ciphertexts[i], targeting
// user:room:{userId}:device:{deviceId} via the standard room
// builder. Each device receives its own ciphertext (one ciphertext
// per device by spec); the originating device is excluded.
//
// Pure socket-side fanout — no DB writes, no Kafka, no outbox. The
// REST clear-chat endpoint (owned elsewhere) performs the durable
// state change; this dispatcher only synchronises the realtime UI
// across the user's devices.
//
// Onion: depends on the application Emitter port and the domain
// room builder (room.UserDevice — package-level domain function,
// not injected). No infrastructure imports.
package directmessageclearsync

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

// Service implements directmessage.DirectMessageClearSyncDispatcher.
// Sibling of directmessagedeleteformesync.Service — same struct-copy-
// then-mutate per-device fan-out pattern, even narrower payload
// (just ciphertext, no chatId).
type Service struct {
	emit port.Emitter
}

// NewService wires the dispatcher from its single dependency. The
// room builder lives in domain (room.UserDevice) and is imported
// directly — same convention as the sibling dispatchers.
func NewService(emit port.Emitter) *Service {
	return &Service{emit: emit}
}

// Dispatch fans the clear-chat sync out to the user's companion
// devices.
//
// Mirrors the delete-for-me sibling's pattern:
//
//   - Base payload built ONCE outside the loop; each iteration COPIES
//     the base (Go value semantics) and overrides only Ciphertext.
//     Mutating a shared struct in the loop is the aliasing trap.
//   - One emit per device — each device's ciphertext differs, so a
//     single multi-room broadcast can't fit.
//   - Per-device failure isolation: a per-device emit error logs +
//     continues. Best-effort by contract.
//   - OriginatingDeviceID exclusion: the submitting device already
//     applied the clear locally; echoing it back would be a no-op
//     duplicate.
//
// Sequential N single-room emits (no errgroup, no goroutines): the
// fanout is bounded by MaxClearSyncCiphertextsPerEvent (6), each
// emit is sub-millisecond in-process work. Sequential is the
// established pattern across the companion-fanout phases.
//
// Returns nil in the steady state — best-effort contract; per-device
// failures are swallowed internally.
//
// TODO(persist-offline-sync): persist the per-device ciphertext for
// devices that are offline at the time of fanout, so they can apply
// the clear on reconnect via the undelivered:event:list flow. Wire
// this AND the delete-for-me-sync AND the delete-for-everyone-sync
// to the same offline-queue path — they share the persistence
// semantics.
//
// TODO(undelivered-event-replay): integrate with the existing
// undelivered:event:list placeholder so offline devices receive
// queued clear-chat ciphertexts alongside any other queued events.
func (s *Service) Dispatch(ctx context.Context, in directmessage.ClearSyncDispatchInput) error {
	if len(in.Ciphertexts) == 0 {
		return nil
	}

	base := directmessage.DirectMessageClearedEvent{
		// SenderDeviceID identifies WHICH of the user's devices
		// originated the clear. Reuses in.OriginatingDeviceID (same
		// value as session.DeviceID) — named for its role on the
		// wire vs. inside the dispatcher loop. Set ONCE on base;
		// every per-device struct-copy inherits it for free.
		SenderDeviceID: in.OriginatingDeviceID,
		// Ciphertext is set per-device below.
	}

	for _, item := range in.Ciphertexts {
		if in.OriginatingDeviceID != "" && item.DeviceID == in.OriginatingDeviceID {
			// The submitting device already applied the clear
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
			response.Success(event.DirectMessageCleared, payload),
		); err != nil {
			// TODO(observability): log + metric the per-device emit
			// failure with userId + deviceId. Continue iterating so
			// other companion devices still receive the sync.
			// NOTE: NEVER log the ciphertext.
			fmt.Fprintf(os.Stderr,
				"direct-message-clear-sync: emit failed: user=%s device=%s err=%v\n",
				in.UserID, item.DeviceID, err,
			)
			continue
		}
	}

	return nil
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.DirectMessageClearSyncDispatcher = (*Service)(nil)
