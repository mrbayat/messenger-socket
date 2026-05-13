// Package directmessagesendersync is the application-layer placeholder
// for sender multi-device synchronization on DIRECT_MESSAGE_SEND.
//
// CURRENT PHASE: structure only. The struct is empty, the constructor
// takes no parameters, and Dispatch's body is `return nil`. The TODO
// inside Dispatch describes the eventual flow; the future
// implementation will introduce dependencies (active-device lookup,
// emitter, room builder) and fill the body. The integration point in
// the handler, the input contract, and the DI registration all lock
// in now so the future phase is purely additive.
//
// Onion: domain interface lives in internal/domain/chat/directmessage
// (sender_sync.go); this package satisfies it from the application
// layer. No infrastructure imports today (and intentionally — the
// placeholder must not pull in dependencies it doesn't yet use).
package directmessagesendersync

import (
	"context"

	"github.com/matfa/api-gateway-websocket/internal/domain/chat/directmessage"
)

// Service implements directmessage.SenderDeviceSyncDispatcher as a
// no-op placeholder. ZERO fields by design — adding dependencies now
// would create unused injections, force DI rewiring when the real
// implementation lands, and tempt readers to "save time" by sketching
// the implementation prematurely. The empty struct + no-arg
// constructor is the most honest shape for "the integration contract
// exists; the behavior does not, yet."
type Service struct{}

// NewService constructs the placeholder. No dependencies today; the
// future implementation will introduce them (and the DI graph will
// gain edges at that point, not now).
func NewService() *Service {
	return &Service{}
}

// Dispatch is the placeholder no-op. Returns nil unconditionally.
//
// TODO: Implement sender multi-device synchronization flow.
//
// Deliver the just-sent message to all active sender devices EXCEPT
// the originating device (in.OriginatingDeviceID — already has the
// message because it sent the request).
//
// Expected future implementation:
//
//  1. Resolve the sender's active devices via the active-device
//     lookup service (to be introduced).
//  2. Filter out in.OriginatingDeviceID — that device is the source
//     and must not receive a duplicate. String-equality match;
//     defensive against empty-string IDs.
//  3. For each remaining sender device:
//     a. Locate the per-device ciphertext in in.Devices (sender
//        devices are addressed in the same per-device list as
//        receiver devices; schema partitioning is a future-phase
//        DTO concern — see TODO(e2ee) on SenderDeviceSyncInput).
//     b. Build a per-device "your message synced" payload using
//        struct-copy-then-mutate (the same anti-aliasing pattern
//        the receiver dispatcher uses — a single shared payload
//        re-broadcast could cause last-write-wins ciphertext
//        delivery to every device).
//     c. Emit via the Emitter port to UserDevice(SenderUserID,
//        senderDeviceID) — same room shape the receiver fan-out
//        uses; UserDevice is already defined in
//        internal/domain/chat/room.
//  4. For sender devices that aren't currently connected: enqueue
//     for offline sync (cross-consumer pattern, separate phase).
//
// Design constraints for the future implementation:
//
//   - Per-device payloads (struct copy + Ciphertext override), NOT
//     one shared payload — anti-aliasing rule, same as the receiver
//     dispatcher.
//   - Best-effort: per-device emit failures are isolated; one failed
//     device must NOT abort the others.
//   - Sync vs async (via the shared AsyncRunner) is the
//     implementation phase's call. Sync mirrors the receiver
//     dispatcher and is the safer default; async via AsyncRunner
//     fits if the sender ack latency proves too high under load.
//   - in.OriginatingDeviceID is empty today (auth not yet wired) —
//     once auth lands, the call site populates it from the
//     authenticated socket session.
func (s *Service) Dispatch(_ context.Context, _ directmessage.SenderDeviceSyncInput) error {
	return nil
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.SenderDeviceSyncDispatcher = (*Service)(nil)
