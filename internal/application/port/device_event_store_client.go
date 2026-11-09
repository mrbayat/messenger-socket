package port

import (
	"context"

	"socket-gateway-service/internal/domain/deviceeventstore"
)

// DeviceEventStoreClient is the application-side abstraction over the
// device-event-store gRPC service. Methods take and return domain /
// clean Go types so use cases never import the generated protobuf
// package — that translation is the infrastructure adapter's job.
//
// All methods are context-aware: the caller's deadline / cancellation
// propagates to the gRPC call. The infrastructure layer also applies a
// per-service default timeout from config so callers without their own
// deadline still get one.
//
// CURRENT CONSUMERS:
//
//   - LoadBatch: Phase 3 device replay (devicereplay.Service.LoadBatch)
//     via devicesync / IDENTIFY / DEVICE_SYNC_NEXT.
//   - AppendBatch: DIRECT_MESSAGE_SEND (directmessagesendpersist, with
//     idempotency keys), EDIT_DIRECT_MESSAGE (editdirectmessagepersist,
//     without keys), DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC
//     (directmessagedeleteforeveryonepersist, without keys),
//     DIRECT_MESSAGE_DELETE_FOR_ME_SYNC (directmessagedeleteformepersist,
//     without keys), DIRECT_MESSAGE_DELETE_CHAT_SYNC
//     (directmessagedeletechatpersist, without keys),
//     DIRECT_MESSAGE_CLEAR_SYNC (directmessageclearpersist, stored as
//     DIRECT_MESSAGE_CLEARED, without keys), user:sync:contacts
//     (usersynccontacts, Kafka-triggered, without keys) and
//     SESSION_LOGOUT (sessionlogout, Kafka-triggered, without keys).
//     Live PIN_CHAT_SYNC / ARCHIVE_CHAT_SYNC no longer AppendBatch —
//     they write chat-state flags and RouteToUser plaintext; historical
//     ciphertext rows remain LoadBatch-replayable via WireMappings.
//     Every production device event that still uses the store persists
//     through AppendBatch.
type DeviceEventStoreClient interface {
	// LoadBatch returns one page of persisted device events whose
	// device_seq is strictly greater than deviceEventSeq. HasMore is
	// true when more rows exist beyond this page (limit+1 pagination).
	// NextSeq is the highest device_seq in the returned page (or the
	// cursor the caller should advance to); see the upstream service
	// contract for exact cursor semantics.
	LoadBatch(ctx context.Context, deviceID string, deviceEventSeq int64) (LoadBatchResult, error)

	// AppendBatch persists entries in one call and returns the
	// store-assigned device_seq of each, in request order. The adapter
	// does not validate the response length; callers that correlate
	// results by index must check it.
	AppendBatch(ctx context.Context, entries []deviceeventstore.AppendEntry) ([]deviceeventstore.AppendedEvent, error)
}

// LoadBatchResult is the clean-Go shape of LoadBatchResponse.
type LoadBatchResult struct {
	Events  []deviceeventstore.Entity
	NextSeq int64
	HasMore bool
}
