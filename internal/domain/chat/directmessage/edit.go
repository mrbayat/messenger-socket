package directmessage

import "context"

// EditDirectChatMessagePayload is the inbound wire shape for
// EDIT_DIRECT_MESSAGE. JSON tags use lowerCamelCase to match the
// cross-platform producer contract.
//
// Intentionally minimal vs DirectChatMessagePayload: an edit
// supplies just the message identifier + the new per-device
// ciphertexts. No messageType (the message already has one), no
// replyToMessageId / isForward (those are properties of the
// original send), no timestamp (the gateway never reads inbound
// edit timestamps — the ciphertext itself carries any client-side
// edit-timestamp the client wants to embed).
//
// Envelopes shape is REUSED from DIRECT_MESSAGE_SEND — same
// MessageEnvelope type, same IsSenderCompanion routing semantics.
// One edit can carry envelopes for both the receiver's devices and
// the sender's companion devices, interleaved; the two dispatchers
// each filter the full slice on IsSenderCompanion.
type EditDirectChatMessagePayload struct {
	MessageID      string            `json:"messageId"`
	ChatID         string            `json:"chatId"`
	ReceiverUserID string            `json:"receiverUserId"`
	Envelopes      []MessageEnvelope `json:"envelopes"`
}

// EditDirectMessageValidator is the application-side abstraction
// over the structural validator for EDIT_DIRECT_MESSAGE. Same
// contract semantics as DirectMessageSendValidator:
//   - returns nil on the happy path
//   - returns a non-nil error (errors.Join of per-field violations)
//     on rejection, for SERVER-side observability only
//   - the wire-level error is the centralised BAD_REQUEST envelope;
//     the returned error's text NEVER reaches the client
//
// Validation is a pure function: no context, no I/O, no business
// state. Block-state, message-ownership, and rate-limiting are
// separate concerns layered on top.
type EditDirectMessageValidator interface {
	Validate(p EditDirectChatMessagePayload) error
}

// EditDirectMessageResponseData is the payload nested under `data`
// in the ACK envelope. Minimal by design: just {chatId, messageId}.
// The originating client already knows what it asked to edit; the
// ack confirms the gateway accepted the request.
type EditDirectMessageResponseData struct {
	ChatID    string `json:"chatId"`
	MessageID string `json:"messageId"`
}

// EditDirectMessageResponseEnvelope is the outbound wire shape on
// successful acceptance. Top-level discriminator ({event, status,
// data}) mirrors every other response envelope in the gateway.
type EditDirectMessageResponseEnvelope struct {
	Event  string                        `json:"event"`
	Status string                        `json:"status"`
	Data   EditDirectMessageResponseData `json:"data"`
}

// EditDeliveryDispatchInput carries everything the receiver-side
// edit fanout needs. SenderDeviceID is the authenticated session's
// deviceId, forwarded from the handler so every per-device wire
// payload identifies WHICH of the sender's devices issued the edit.
type EditDeliveryDispatchInput struct {
	MessageID      string
	ChatID         string
	ReceiverUserID string
	SenderUserID   string
	SenderDeviceID string

	// Envelopes is the FULL inbound slice — both receiver and
	// sender-companion entries interleaved. The receiver dispatcher
	// iterates only IsSenderCompanion == false envelopes; the
	// sibling sender-companion dispatcher does the inverse. Both
	// seeing the full slice and filtering in their own loops is
	// zero-allocation routing on the hot path (same pattern as
	// DIRECT_MESSAGE_SEND).
	Envelopes []MessageEnvelope
}

// EditDirectMessageDeliveryDispatcher fans out EDIT_DIRECT_MESSAGE
// to each of the receiver's devices, with that device's specific
// ciphertext. Best-effort contract: per-device emit failures are
// isolated inside the implementation (logged + continued); the
// dispatcher returns nil in the steady state.
type EditDirectMessageDeliveryDispatcher interface {
	Dispatch(ctx context.Context, in EditDeliveryDispatchInput) error
}

// EditSenderDeviceSyncInput carries everything the sender-companion
// fanout needs. OriginatingDeviceID identifies the device that
// submitted the EDIT_DIRECT_MESSAGE request; the dispatcher MUST
// exclude that device from the fanout (it already has the edit).
type EditSenderDeviceSyncInput struct {
	MessageID      string
	ChatID         string
	ReceiverUserID string
	SenderUserID   string

	// OriginatingDeviceID identifies the device that submitted the
	// EDIT_DIRECT_MESSAGE request. The companion dispatcher's loop
	// skips any envelope whose DeviceID matches this value to avoid
	// a "your own edit" duplicate to the device that issued it.
	OriginatingDeviceID string

	// Envelopes is the FULL inbound slice — see
	// EditDeliveryDispatchInput.Envelopes for the routing rationale.
	Envelopes []MessageEnvelope
}

// EditDirectMessageSenderSyncDispatcher fans EDIT_DIRECT_MESSAGE_SYNC
// out to the sender's OTHER devices when the sender edits a message.
// Sender-companion-only — receivers are handled by
// EditDirectMessageDeliveryDispatcher.
//
// Symmetric in naming and signature with the receiver dispatcher;
// the two are kept as separate types because they serve different
// audiences (sender vs receiver devices) and conflating them onto
// one interface would obscure intent.
type EditDirectMessageSenderSyncDispatcher interface {
	Dispatch(ctx context.Context, in EditSenderDeviceSyncInput) error
}
