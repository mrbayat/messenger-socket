package directmessage

// DirectMessageClearSyncPayload is the INBOUND DTO. ChatID is
// required: the gateway deletes the user's chat state for it in
// message-state-service, then tells the user's other devices which
// chat was cleared.
type DirectMessageClearSyncPayload struct {
	ChatID string `json:"chatId"`
}

// MIGRATION NOTE: the legacy DirectMessageClearedEvent type
// (previously the fanout payload on the legacy "message" Socket.IO
// channel) has been removed. The clear-sync fanout is persisted
// through DeviceEventStore AppendBatch (directmessageclearpersist,
// store event_type DIRECT_MESSAGE_CLEARED) and emitted with the
// store-assigned seqs under the wire event DIRECT_MESSAGE_CLEAR_SYNC;
// the per-device payload type is deviceevent.DirectMessageClearedPayload.
//
// What stays here: the inbound DTO + validator + persist input + ACK
// payload. The handler still
// emits the ACK on the legacy "message" channel because ACKs are
// ephemeral protocol confirmations, not persistent client state
// transitions — only the latter belong on the substrate.

// DirectMessageClearSyncAckPayload is the ACK payload sent back to
// the originating socket. EMPTY by spec — marshals to {} via the
// zero-field struct. A named type (vs. inline `struct{}{}`) documents
// the intent and gives a stable spot to add fields if the contract
// ever evolves.
type DirectMessageClearSyncAckPayload struct{}

// DirectMessageClearSyncValidator is the application-side validation
// contract. Mirrors the other per-event validators: pure function
// (no context, no I/O), errors.Join-composed multi-violation,
// returned error is observability-only — the wire response is the
// categorical BAD_REQUEST via SocketErrorResponder.
type DirectMessageClearSyncValidator interface {
	Validate(p DirectMessageClearSyncPayload) error
}

// ClearSyncDispatchInput is what the handler hands to the
// directmessageclearpersist orchestrator.
//
// UserID owns every persisted row (companion-only fanout). DeviceIDs
// are the user's other devices (from GetOtherUserDeviceIDs); every
// one gets the same ChatID. OriginatingDeviceID is excluded again
// defensively: the submitting device already applied the clear
// locally.
type ClearSyncDispatchInput struct {
	UserID              string
	OriginatingDeviceID string
	ChatID              string
	DeviceIDs           []string
}
