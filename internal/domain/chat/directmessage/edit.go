package directmessage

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
// the sender's companion devices, interleaved; the receiver and
// companion sides each filter the full slice on IsSenderCompanion.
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
// edit rows need (editdirectmessagedelivery.Targets). SenderDeviceID
// is the authenticated session's deviceId, forwarded from the handler
// so every per-device payload identifies WHICH of the sender's devices
// issued the edit.
type EditDeliveryDispatchInput struct {
	MessageID      string
	ChatID         string
	ReceiverUserID string
	SenderUserID   string
	SenderDeviceID string

	// Envelopes is the FULL inbound slice — both receiver and
	// sender-companion entries interleaved. The receiver side keeps
	// only IsSenderCompanion == false envelopes; the sender-companion
	// side does the inverse (same pattern as DIRECT_MESSAGE_SEND).
	Envelopes []MessageEnvelope
}

// EditSenderDeviceSyncInput carries everything the sender-companion
// edit rows need (editdirectmessagesendersync.Targets).
// OriginatingDeviceID identifies the device that submitted the
// EDIT_DIRECT_MESSAGE request; it is excluded from the companion rows
// (it already has the edit and receives the ack instead).
type EditSenderDeviceSyncInput struct {
	MessageID      string
	ChatID         string
	ReceiverUserID string
	SenderUserID   string

	// OriginatingDeviceID identifies the device that submitted the
	// EDIT_DIRECT_MESSAGE request. Any envelope whose DeviceID matches
	// this value is skipped to avoid a "your own edit" duplicate to the
	// device that issued it.
	OriginatingDeviceID string

	// Envelopes is the FULL inbound slice — see
	// EditDeliveryDispatchInput.Envelopes for the routing rationale.
	Envelopes []MessageEnvelope
}
