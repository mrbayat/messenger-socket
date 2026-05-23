// Package directmessagedeleteforeveryonesync is the application-layer
// implementation of
// directmessage.DirectMessageDeleteForEveryoneSyncDispatcher. It fans
// a "delete for everyone" tombstone out to BOTH the receiver's
// devices AND the sender's own companion devices in a single inbound
// event. The originating device (the sender's authenticated device)
// is excluded.
//
// Routing: one emit per Messages[i]. The per-item IsSenderCompanion
// flag picks the target userId:
//
//   - IsSenderCompanion == true  → user:room:{senderUserId}:device:{deviceId}
//   - IsSenderCompanion == false → user:room:{receiverId}:device:{deviceId}
//
// Same flag and same routing logic the DIRECT_MESSAGE_SEND envelope
// refactor introduced for its dual dispatcher path (senderDeviceSync
// + receiver delivery).
//
// Pure socket-side fanout — no DB writes, no Kafka, no outbox. The
// REST DeleteMessages endpoint owns the durable delete; this
// dispatcher only synchronises the realtime UI across the affected
// devices.
//
// Onion: depends on the application Emitter port and the domain
// room builder (room.UserDevice — package-level domain function,
// not injected). No infrastructure imports.
package directmessagedeleteforeveryonesync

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
// directmessage.DirectMessageDeleteForEveryoneSyncDispatcher. Sibling
// of directmessagedeleteformesync.Service — same struct-copy-then-
// mutate per-device fan-out pattern, extended with
// IsSenderCompanion-driven target-user routing.
type Service struct {
	emit port.Emitter
}

// NewService wires the dispatcher from its single dependency. The
// room builder lives in domain (room.UserDevice) and is imported
// directly — same convention as the sibling dispatchers.
func NewService(emit port.Emitter) *Service {
	return &Service{emit: emit}
}

// Dispatch fans the delete-for-everyone tombstone out to the
// receiver's devices and the sender's companion devices.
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
//
// The new piece (vs. the delete-for-me variant):
//
//   - Target userId is picked per-message by IsSenderCompanion.
//   - Originating-device exclusion is GATED by IsSenderCompanion ==
//     true. The originating device is ALWAYS the sender's own
//     authenticated device — it cannot be a receiver device
//     (different user). A bare "msg.DeviceID == OriginatingDeviceID"
//     check could wrongly skip a receiver device that coincidentally
//     shares a deviceID string with the sender's auth device
//     (deviceIDs are per-user, not globally unique). The guarded
//     form is the correct one.
//
// Sequential N single-room emits (no errgroup, no goroutines): the
// fanout is bounded by MaxDeleteForEveryoneMessagesPerEvent (6),
// each emit is sub-millisecond in-process work, and the parallelism
// analysis from the prior dispatch phases concluded sequential is
// the right shape for this size of fanout. errgroup's first-error
// cancellation is the wrong primitive anyway — it would cut short
// other devices on the first per-device failure, opposite of the
// best-effort contract.
//
// Returns nil in the steady state — best-effort contract; the
// dispatcher swallows per-device failures internally.
//
// TODO(persist-offline-sync): persist per-device tombstones for
// receiver and sender-companion devices that are offline at fanout
// time, so they can replay the deletion on reconnect.
//
// TODO(undelivered-event-replay): integrate with the existing
// undelivered:event:list flow so offline devices receive queued
// delete-for-everyone tombstones alongside any other queued events.
//
// TODO(encrypted-tombstone-persistence): when the offline-device
// queue is built, decide whether the encrypted tombstone is the
// stored form or a derived representation; align with the broader
// E2EE storage model.
//
// TODO(distributed-sync-guarantees): currently the fanout is
// best-effort per-device. A future phase may require stronger
// guarantees (per-device delivery confirmation across gateway
// instances, similar to MessageAckTracker for DELIVERED/SEEN).
func (s *Service) Dispatch(ctx context.Context, in directmessage.DeleteForEveryoneSyncDispatchInput) error {
	if len(in.Messages) == 0 {
		return nil
	}

	base := directmessage.DirectMessageDeletedForEveryoneEvent{
		ChatID: in.ChatID,
		// SenderID identifies WHICH user issued the delete-for-
		// everyone. Reuses in.SenderUserID (= session.UserID; the
		// authenticated user, by definition the sender). Identical
		// across receiver and companion emits — receiver devices
		// need this to know who issued the delete; companion devices
		// already know it's themselves but receive the same wire
		// shape for consistency. Set ONCE on base.
		SenderID: in.SenderUserID,
		// SenderDeviceID identifies WHICH of the sender's devices
		// originated the delete. Reuses in.OriginatingDeviceID (same
		// value as session.DeviceID; the sender's authenticated
		// device). Identical across receiver-side and companion-side
		// emits — the routing differs (target user picked per item by
		// IsSenderCompanion) but the field's value is the same. Set
		// ONCE on base; every per-device struct-copy inherits it.
		SenderDeviceID: in.OriginatingDeviceID,
		// Ciphertext is set per-device below.
	}

	for _, msg := range in.Messages {
		// Pick the target userId based on the companion flag.
		//   true  → sender's own companion device
		//   false → receiver device
		var targetUserID string
		if msg.IsSenderCompanion {
			targetUserID = in.SenderUserID
		} else {
			targetUserID = in.ReceiverID
		}

		// Companion-gated originating-device exclusion. The
		// originating device is the SENDER's authenticated device; it
		// cannot be a receiver device (different user). Gating by
		// IsSenderCompanion prevents wrongly dropping a receiver
		// device whose deviceID happens to match the sender's auth
		// deviceID — deviceIDs are per-user, not globally unique.
		if msg.IsSenderCompanion && in.OriginatingDeviceID != "" && msg.DeviceID == in.OriginatingDeviceID {
			continue
		}

		// Defensive — validation upstream should reject these.
		if msg.DeviceID == "" || msg.Ciphertext == "" {
			continue
		}

		// Defensive — if a receiver-side entry slipped through with
		// no ReceiverID populated (validation enforces ReceiverID
		// non-empty, but the dispatcher is the second line of
		// defence), skip rather than emit to user:room::device:
		// {deviceId}.
		if targetUserID == "" {
			continue
		}

		// Struct copy — each iteration gets an independent payload.
		payload := base
		payload.Ciphertext = msg.Ciphertext

		target := room.UserDevice(targetUserID, msg.DeviceID)

		if err := s.emit.EmitToRooms(
			ctx,
			[]string{target},
			response.Success(event.DirectMessageDeletedForEveryone, payload),
		); err != nil {
			// TODO(observability): log + metric the per-device emit
			// failure with senderUserId + receiverId + targetUserId
			// + deviceId + chatId. Continue iterating so other
			// devices still receive the sync.
			// NOTE: NEVER log the ciphertext.
			fmt.Fprintf(os.Stderr,
				"direct-message-delete-for-everyone-sync: emit failed: sender=%s receiver=%s target=%s device=%s chat=%s err=%v\n",
				in.SenderUserID, in.ReceiverID, targetUserID, msg.DeviceID, in.ChatID, err,
			)
			continue
		}
	}

	return nil
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.DirectMessageDeleteForEveryoneSyncDispatcher = (*Service)(nil)
