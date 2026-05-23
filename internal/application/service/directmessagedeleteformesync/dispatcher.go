// Package directmessagedeleteformesync is the application-layer
// implementation of directmessage.DirectMessageDeleteForMeSyncDispatcher.
// It fans a "delete for me" tombstone out to the originating user's
// COMPANION devices — every device the same user has connected
// EXCEPT the one that submitted the request — so a delete on one
// device shows up instantly on the user's other devices.
//
// Routing: one emit per Messages[i], targeting
// user:room:{userId}:device:{deviceId} via the standard room
// builder. Each device receives its own ciphertext (one ciphertext
// per device by spec); the originating device is excluded.
//
// Pure socket-side fanout — no DB writes, no Kafka, no outbox. The
// REST DeleteMessages endpoint owns the durable delete; this
// dispatcher only synchronises the realtime UI across the user's
// devices.
//
// Onion: depends on the application Emitter port and the domain
// room builder (room.UserDevice — package-level domain function, not
// injected). No infrastructure imports.
package directmessagedeleteformesync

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

// Service implements directmessage.DirectMessageDeleteForMeSyncDispatcher.
// Sibling of directmessagesendersync.Service — same struct-copy-
// then-mutate per-device fan-out pattern, narrower payload (no
// message metadata; just chatId + ciphertext).
type Service struct {
	emit port.Emitter
}

// NewService wires the dispatcher from its single dependency. The
// room builder lives in domain (room.UserDevice) and is imported
// directly — same convention as the sibling sender-sync dispatcher.
func NewService(emit port.Emitter) *Service {
	return &Service{emit: emit}
}

// Dispatch fans the delete-for-me tombstone out to the user's
// companion devices.
//
// Mirrors the sender-sync dispatcher's pattern:
//
//   - Base payload built ONCE outside the loop; each iteration
//     COPIES the base (Go value semantics) and overrides only
//     Ciphertext. Mutating a shared struct in the loop is the
//     aliasing trap — the last-set ciphertext could be delivered to
//     every device depending on the adapter's marshal timing.
//   - One emit per device. Each device's ciphertext differs, so a
//     single multi-room broadcast can't fit (it would deliver one
//     ciphertext to every device room). N single-room emits is the
//     right shape for many-payloads-one-room-each.
//   - Per-device failure isolation: a per-device emit error logs +
//     continues. One transient adapter blip must not cascade to the
//     other devices. Best-effort by contract.
//   - OriginatingDeviceID exclusion: the device that submitted the
//     DIRECT_MESSAGE_DELETE_FOR_ME_SYNC already applied the deletion
//     locally — echoing it back would be a no-op duplicate.
//
// Sequential N single-room emits (no errgroup, no goroutines): the
// fanout is bounded by MaxDeleteForMeMessagesPerEvent (6), each emit
// is sub-millisecond in-process work, and the parallelism analysis
// from the sender-sync phase concluded sequential is the right shape
// for this size of fanout. errgroup's first-error cancellation is
// the wrong primitive anyway — it would cut short other devices on
// the first per-device failure, opposite of the best-effort contract.
//
// Returns nil in the steady state — the handler ignores the return
// value (best-effort contract); the dispatcher swallows per-device
// failures internally so the caller never branches on them.
//
// TODO(persist-offline-sync): persist the per-device tombstone for
// devices that are offline at the time of fanout (write to an outbox
// row keyed by (userId, deviceId) or a dedicated
// undelivered_device_events table) so they can replay the deletion
// when they next connect.
//
// TODO(undelivered-event-replay): integrate with the existing
// undelivered:event:list flow so offline devices receive queued
// delete-for-me tombstones on next connect alongside any other
// queued events.
//
// TODO(encrypted-tombstone-sync): support a distinct encrypted
// tombstone type if the cryptographic model evolves beyond the
// current opaque per-device ciphertext approach (e.g., signed
// tombstone with explicit message-id list).
func (s *Service) Dispatch(ctx context.Context, in directmessage.DeleteForMeSyncDispatchInput) error {
	if len(in.Messages) == 0 {
		return nil
	}

	base := directmessage.DirectMessageDeletedForMeEvent{
		ChatID: in.ChatID,
		// SenderDeviceID identifies WHICH of the user's devices
		// originated the delete. Reuses in.OriginatingDeviceID (same
		// value as session.DeviceID) — named for its role on the
		// wire vs. inside the dispatcher loop. Set ONCE on base;
		// every per-device struct-copy inherits it for free.
		SenderDeviceID: in.OriginatingDeviceID,
		// Ciphertext is set per-device below.
	}

	for _, msg := range in.Messages {
		if in.OriginatingDeviceID != "" && msg.DeviceID == in.OriginatingDeviceID {
			// The submitting device already applied the deletion
			// locally — don't echo it back.
			continue
		}
		if msg.DeviceID == "" || msg.Ciphertext == "" {
			// Validation upstream should reject these; defensive
			// skip rather than building an "" room or emitting an
			// empty ciphertext.
			continue
		}

		// Struct copy — each iteration gets an independent payload.
		payload := base
		payload.Ciphertext = msg.Ciphertext

		target := room.UserDevice(in.UserID, msg.DeviceID)

		if err := s.emit.EmitToRooms(
			ctx,
			[]string{target},
			response.Success(event.DirectMessageDeletedForMe, payload),
		); err != nil {
			// TODO(observability): log + metric the per-device emit
			// failure with userId + deviceId + chatId. Continue
			// iterating so other companion devices still receive the
			// sync — one device's adapter blip must NOT cascade.
			// NOTE: NEVER log the ciphertext.
			fmt.Fprintf(os.Stderr,
				"direct-message-delete-for-me-sync: emit failed: user=%s device=%s chat=%s err=%v\n",
				in.UserID, msg.DeviceID, in.ChatID, err,
			)
			continue
		}
	}

	return nil
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.DirectMessageDeleteForMeSyncDispatcher = (*Service)(nil)
