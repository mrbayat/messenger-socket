package directmessage

// DirectMessageDeleteChatSyncPayload is the INBOUND DTO. ChatID is
// required: the gateway deletes the user's chat state for it in
// message-state-service, then tells the user's other devices which
// chat was deleted.
type DirectMessageDeleteChatSyncPayload struct {
	ChatID string `json:"chatId"`
}

// MIGRATION NOTE: the legacy DirectMessageChatDeletedEvent type
// (previously the fanout payload built by this flow's dispatcher
// and emitted via response.Success) has been removed. The chat-
// delete-sync fanout is persisted through DeviceEventStore AppendBatch
// (directmessagedeletechatpersist) and emitted with the store-assigned
// seqs on the project-standard "message" channel; the public wire
// payload type is
// directmessagedeletechatsync.DirectMessageChatDeletedWirePayload
// (per-event, co-located with the emitter).
//
// What stays here: the inbound DTO + validator + persist input + ACK
// payload. The handler still
// emits the ACK on the legacy "message" channel because ACKs are
// ephemeral protocol confirmations, not persistent client state
// transitions — only the latter belong on the substrate's
// device_seq-allocated path.

// DirectMessageDeleteChatSyncAckPayload is the ACK payload sent back
// to the originating socket. EMPTY by spec — marshals to {} via the
// zero-field struct, same as the clear-sync ACK.
type DirectMessageDeleteChatSyncAckPayload struct{}

// DirectMessageDeleteChatSyncValidator is the application-side
// validation contract. Mirrors the sibling per-event validators:
// pure function (no context, no I/O), errors.Join-composed
// multi-violation, returned error is observability-only — the wire
// response is the categorical BAD_REQUEST via SocketErrorResponder.
type DirectMessageDeleteChatSyncValidator interface {
	Validate(p DirectMessageDeleteChatSyncPayload) error
}

// DeleteChatSyncDispatchInput is what the handler hands to the
// directmessagedeletechatpersist orchestrator.
//
// UserID owns every persisted row (companion-only fanout). DeviceIDs
// are the user's other devices (from GetOtherUserDeviceIDs); every
// one gets the same ChatID. OriginatingDeviceID is excluded again
// defensively: the submitting device already applied the delete
// locally.
type DeleteChatSyncDispatchInput struct {
	UserID              string
	OriginatingDeviceID string
	ChatID              string
	DeviceIDs           []string
}
