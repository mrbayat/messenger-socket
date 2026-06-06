// Package call holds the domain types and contracts for the
// voice/video call-signaling flow. Pure Go — no infrastructure
// imports. The first event in this flow is CALL_START (see the
// callstart handler); CALL_ANSWER / CALL_REJECT / CALL_END land in
// future phases and will reuse the CallSignalingData state stored
// here.
package call

// CallType is the medium of a call. Closed enum: VOICE | VIDEO.
type CallType string

const (
	CallTypeVoice CallType = "VOICE"
	CallTypeVideo CallType = "VIDEO"
)

// IsValid reports whether c is one of the known call types.
func (c CallType) IsValid() bool {
	return c == CallTypeVoice || c == CallTypeVideo
}

// ChatType is the conversation scope a call belongs to. Closed enum:
// DIRECT | GROUP. Group-call fan-out (multiple callees) is a future
// phase; this phase treats CalleeID as a single user regardless of
// ChatType.
type ChatType string

const (
	ChatTypeDirect ChatType = "DIRECT"
	ChatTypeGroup  ChatType = "GROUP"
)

// IsValid reports whether c is one of the known chat types.
func (c ChatType) IsValid() bool {
	return c == ChatTypeDirect || c == ChatTypeGroup
}

// CallStatus is the lifecycle state of a call room. Defaults to
// "ringing" on creation; future phases transition it to "active"
// (answered), "rejected" (declined/blocked), or "ended".
type CallStatus string

const (
	CallStatusRinging  CallStatus = "ringing"
	CallStatusActive   CallStatus = "active"
	CallStatusRejected CallStatus = "rejected"
	CallStatusEnded    CallStatus = "ended"
)

// StartCallPayload is the inbound wire shape for CALL_START. JSON
// tags use lowerCamelCase to match the cross-platform producer
// contract. The server NEVER trusts a client-supplied caller
// identity — callerId is sourced from the authenticated session, not
// this payload.
type StartCallPayload struct {
	CalleeID string   `json:"calleeId"`
	CallType CallType `json:"callType"`
	ChatType ChatType `json:"chatType"`
}

// CallSignalingData is the ephemeral call-room state persisted in
// Redis at call:room:{callRoomId} with a TTL. Holds everything the
// follow-up signaling events (answer/reject/end) need to validate and
// route without re-deriving it from the socket.
type CallSignalingData struct {
	CallerID   string     `json:"callerId"`
	CalleeID   string     `json:"calleeId"`
	CallType   CallType   `json:"callType"`
	ChatType   ChatType   `json:"chatType"`
	CallStatus CallStatus `json:"callStatus"`
}

// StartCallRingingData is the `data` payload of the CALL_RINGING
// event emitted to the CALLER socket. The caller already knows every
// other detail of their own outgoing call (they just sent the DTO);
// the only new fact is the server-assigned callRoomId.
type StartCallRingingData struct {
	CallRoomID string `json:"callRoomId"`
}

// StartCallIncomingData is the `data` payload of the CALL_INCOMING
// event emitted to the CALLEE's personal room. Exactly three fields
// by contract — no chatType, no caller display name (PII; resolved
// client-side), no timestamp.
type StartCallIncomingData struct {
	CallRoomID string   `json:"callRoomId"`
	CallerID   string   `json:"callerId"`
	CallType   CallType `json:"callType"`
}

// RejectCallPayload is the inbound wire shape for CALL_REJECTED sent
// BY THE CALLEE to decline a call they received via CALL_INCOMING.
// The server never trusts a client-supplied identity — the declining
// user is the authenticated session, and the call's parties are read
// from the persisted CallSignalingData, not this payload.
type RejectCallPayload struct {
	CallRoomID string `json:"callRoomId"`
}

// CallRoomRef is the minimal `{ callRoomId }` data payload shared by
// the CALL_NOTFOUND event and the server→caller CALL_REJECTED
// notification. Deliberately a single field: CALL_NOTFOUND carries no
// reason (both access-failure branches collapse to the same shape so
// callee/call existence cannot be probed), and the reject
// notification needs only the room id for the caller to correlate.
type CallRoomRef struct {
	CallRoomID string `json:"callRoomId"`
}

// AcceptCallPayload is the inbound wire shape for CALL_ACCEPT sent BY
// THE CALLEE to accept a call they received via CALL_INCOMING. As with
// CALL_REJECTED, the accepting user is the authenticated session and
// the call's parties are read from the persisted CallSignalingData —
// never from this payload.
type AcceptCallPayload struct {
	CallRoomID string `json:"callRoomId"`
}

// CallAcceptedConfig is the TURN/STUN configuration handed to both
// call participants on accept. urls is the list of ICE-server URLs;
// credential is the base64(utf8("username|password")) blob built from
// the Coturn credential pair. Only the caller and the accepting callee
// device ever receive this — TURN credentials are call-scoped secrets.
type CallAcceptedConfig struct {
	URLs       []string `json:"urls"`
	Credential string   `json:"credential"`
}

// CallAcceptedData is the `data` payload of the CALL_ACCEPTED event,
// emitted with the SAME contents to the caller's personal room and to
// the accepting callee socket.
type CallAcceptedData struct {
	CallRoomID string             `json:"callRoomId"`
	Config     CallAcceptedConfig `json:"config"`
}

// JoinCallPayload is the inbound wire shape for CALL_JOIN sent by a
// participant (caller OR callee) joining the media room after accept.
// The joining user is the authenticated session; the call's parties
// are read from the persisted CallSignalingData.
type JoinCallPayload struct {
	CallRoomID string `json:"callRoomId"`
}

// CallDirection is the WebRTC transport direction. Closed enum, LOWER
// case on the wire: send | recv (NOT the uppercase convention used by
// CallType).
type CallDirection string

const (
	CallDirectionSend CallDirection = "send"
	CallDirectionRecv CallDirection = "recv"
)

// IsValid reports whether d is one of the known directions.
func (d CallDirection) IsValid() bool {
	return d == CallDirectionSend || d == CallDirectionRecv
}

// CreateWebRtcPayload is the inbound wire shape for CALL_CREATE_WEBRTC
// sent by a participant (caller OR callee) to obtain a WebRTC transport
// for sending or receiving media.
type CreateWebRtcPayload struct {
	CallRoomID string        `json:"callRoomId"`
	Direction  CallDirection `json:"direction"`
}

// CallCreateWebRtcAckData is the `data` payload of the
// CALL_CREATE_WEBRTC_ACK event, emitted to the requesting socket only.
// It mirrors the media service's CreateWebRtcTransport response
// verbatim — the ice/dtls fields are opaque JSON strings the client
// parses for the mediasoup transport.
type CallCreateWebRtcAckData struct {
	ID             string `json:"id"`
	Direction      string `json:"direction"`
	IceParameters  string `json:"iceParameters"`
	IceCandidates  string `json:"iceCandidates"`
	DtlsParameters string `json:"dtlsParameters"`
}

// ConnectWebRtcPayload is the inbound wire shape for
// CALL_CONNECT_WEBRTC — the second WebRTC handshake step. The client
// sends back the DTLS parameters it generated locally for an existing
// transport. DtlsParameters is opaque JSON the gateway forwards to the
// media service unchanged (never parsed, never logged).
type ConnectWebRtcPayload struct {
	TransportID    string `json:"transportId"`
	CallRoomID     string `json:"callRoomId"`
	DtlsParameters string `json:"dtlsParameters"`
}

// CallConnectWebRtcAckData is the `data` payload of the
// CALL_CONNECT_WEBRTC_ACK event, emitted to the requesting socket
// only. Connected is forwarded verbatim from the media service's
// ConnectWebRtcTransport response — a false value is passed through (NOT
// translated to an error); the client decides how to handle it.
type CallConnectWebRtcAckData struct {
	Connected bool `json:"connected"`
}

// MediaKind is the media stream type a participant produces. Closed
// enum, LOWERCASE on the wire: audio | video.
type MediaKind string

const (
	MediaKindAudio MediaKind = "audio"
	MediaKindVideo MediaKind = "video"
)

// IsValid reports whether k is one of the known media kinds.
func (k MediaKind) IsValid() bool {
	return k == MediaKindAudio || k == MediaKindVideo
}

// ProducePayload is the inbound wire shape for CALL_PRODUCE — a
// participant publishes a media stream. RtpParameters is opaque JSON
// the gateway forwards to the media service unchanged (never parsed,
// never logged).
type ProducePayload struct {
	TransportID   string    `json:"transportId"`
	CallRoomID    string    `json:"callRoomId"`
	Kind          MediaKind `json:"kind"`
	RtpParameters string    `json:"rtpParameters"`
}

// CallProduceAckData is the `data` payload of the CALL_PRODUCE_ACK
// event, emitted to the producing socket only. The publisher uses the
// producer id for later operations (pause/resume/close).
type CallProduceAckData struct {
	ProducerID string `json:"producerId"`
}

// CallNewProducerData is the `data` payload of the CALL_NEW_PRODUCER
// event, broadcast to the rest of the call room (excluding the
// producer). Other participants use the producer id to CALL_CONSUME the
// new stream and kind to decide whether they want it. Exactly two
// fields — no senderUserId/peerId/timestamp.
type CallNewProducerData struct {
	ProducerID string    `json:"producerId"`
	Kind       MediaKind `json:"kind"`
}

// CallJoinAckData is the `data` payload of the CALL_JOIN_ACK event,
// emitted to the joining socket only (per-device). RouterRtpCapabilities
// is the opaque JSON string returned by the media service's CreateRoom
// RPC, forwarded verbatim — the client parses it for device.load().
type CallJoinAckData struct {
	CallRoomID            string `json:"callRoomId"`
	RouterRtpCapabilities string `json:"routerRtpCapabilities"`
}
