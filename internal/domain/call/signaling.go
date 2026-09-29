// Package call holds the domain types and contracts for the
// voice/video call-signaling flow. Pure Go — no infrastructure
// imports. The first event in this flow is CALL_START (see the
// callstart handler); CALL_ANSWER / CALL_REJECT / CALL_END land in
// future phases and will reuse the CallSignalingData state stored
// here.
package call

import "strings"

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
// phase.
type ChatType string

const (
	ChatTypeDirect ChatType = "DIRECT"
	ChatTypeGroup  ChatType = "GROUP"
)

// IsValid reports whether c is one of the known chat types.
func (c ChatType) IsValid() bool {
	return c == ChatTypeDirect || c == ChatTypeGroup
}

// CallStatus is the lifecycle phase of a call room. Closed enum:
// pending | inprogress | rejected | ended.
//
// rejected and ended are both TERMINAL, and the split records WHY the
// call finished: rejected means the callee actively declined it via
// CALL_REJECTED (the call never carried media), ended means it ran its
// course and a participant left via CALL_LEAVED. Neither permits any
// further signaling — the gates below treat them identically.
type CallStatus string

const (
	CallStatusPending    CallStatus = "pending"
	CallStatusInProgress CallStatus = "inprogress"
	CallStatusRejected   CallStatus = "rejected"
	CallStatusEnded      CallStatus = "ended"
)

// IsValid reports whether s is one of the known call statuses.
func (s CallStatus) IsValid() bool {
	return s == CallStatusPending ||
		s == CallStatusInProgress ||
		s == CallStatusRejected ||
		s == CallStatusEnded
}

// AllowsAccept reports whether a call in status s may still be
// accepted. Only pending and inprogress calls are acceptable; the
// terminal statuses (rejected, ended) and any unknown/empty value are
// not.
func (s CallStatus) AllowsAccept() bool {
	return s == CallStatusPending || s == CallStatusInProgress
}

// AllowsRingingAccepted reports whether a call in status s may still
// receive CALL_RINGING_ACCEPTED. Only pending calls qualify; once the
// call has progressed (inprogress) or reached a terminal status
// (rejected/ended), or the status is unknown, the ring-accept signal is
// no longer valid.
func (s CallStatus) AllowsRingingAccepted() bool {
	return s == CallStatusPending
}

// AllowsReject reports whether a call in status s may still be
// declined. Only pending calls qualify: a decline is the answer to a
// RINGING call, so once the call has been accepted (inprogress) or has
// already reached a terminal status (rejected/ended), a late or
// duplicate CALL_REJECTED must not overwrite the newer state.
func (s CallStatus) AllowsReject() bool {
	return s == CallStatusPending
}

// Envelope-count bounds for CALL_START. One ciphertext per callee
// device; at most three target devices per outgoing call.
const (
	MinEnvelopesPerCallStart        = 1
	MaxEnvelopesPerCallStart        = 3
	MaxCallStartReceiverDeviceIDLen = 200
	MaxCallStartCiphertextLen       = 600
)

// CallStartEnvelope is a per-callee-device E2EE blob carried in
// CALL_START and persisted in CallSignalingData.
type CallStartEnvelope struct {
	ReceiverDeviceID string `json:"receiverDeviceID"`
	Ciphertext       string `json:"ciphertext"`
}

// CallSignalingData is the ephemeral call-room state persisted in
// Redis at call:room:{callRoomId} with a TTL. Holds everything the
// follow-up signaling events (answer/reject/end) need to validate and
// route without re-deriving it from the socket.
//
// Status defaults to CallStatusPending at CALL_START; later phases
// will transition it to inprogress / ended.
type CallSignalingData struct {
	CallerID       string              `json:"callerId"`
	CallerDeviceID string              `json:"callerDeviceId"`
	CalleeID       string              `json:"calleeId"`
	CallType       CallType            `json:"callType"`
	ChatType       ChatType            `json:"chatType"`
	Status         CallStatus          `json:"status"`
	Envelopes      []CallStartEnvelope `json:"envelopes"`
}

// IsCallee reports whether userID is the call's callee.
func (d CallSignalingData) IsCallee(userID string) bool {
	return userID != "" && d.CalleeID != "" && d.CalleeID == userID
}

// IsParticipant reports whether userID is the caller or callee.
func (d CallSignalingData) IsParticipant(userID string) bool {
	return d.CallerID == userID || d.IsCallee(userID)
}

// CallMember is one participant device recorded in the
// call:members:{callRoomId} Hash — DeviceID is the Hash field, UserID
// is the Hash value.
type CallMember struct {
	UserID   string
	DeviceID string
}

// StartCallPayload is the inbound wire shape for CALL_START. JSON
// tags use lowerCamelCase to match the cross-platform producer
// contract. The server NEVER trusts a client-supplied caller
// identity — callerId is sourced from the authenticated session, not
// this payload.
type StartCallPayload struct {
	CalleeID  string              `json:"calleeId"`
	CallType  CallType            `json:"callType"`
	ChatType  ChatType            `json:"chatType"`
	Envelopes []CallStartEnvelope `json:"envelopes"`
}

// StartCallRingingData is the `data` payload of the CALL_RINGING
// event emitted to the CALLER socket. The caller already knows every
// other detail of their own outgoing call (they just sent the DTO);
// the only new fact is the server-assigned callRoomId.
type StartCallRingingData struct {
	CallRoomID string `json:"callRoomId"`
}

// CallBusyData is the `data` payload of CALL_BUSY emitted to the
// CALLER socket when the callee cannot take the call (occupied-line
// cover, including when they have blocked the caller). No room is
// created; CalleeID lets the client correlate which outgoing attempt
// this is. No reason field — the caller must not learn they were
// blocked.
type CallBusyData struct {
	CalleeID string `json:"calleeId"`
}

// CallNotAllowedData is the `data` payload of CALL_NOT_ALLOWED emitted
// to the CALLER socket when the callee's calls-privacy setting refuses
// the call. No room is created; CalleeID lets the client correlate the
// outgoing attempt.
type CallNotAllowedData struct {
	CalleeID string `json:"calleeId"`
}

// StartCallIncomingData is the `data` payload of the CALL_INCOMING
// event emitted to one callee device via directed routing. Carries
// the server-assigned room id, caller identity (user + device +
// display name from the authenticated session), call medium, and the
// per-device ciphertext from CALL_START's envelopes entry for that
// device — no chatType, no timestamp.
type StartCallIncomingData struct {
	CallRoomID        string   `json:"callRoomId"`
	CallerID          string   `json:"callerId"`
	CallerDeviceID    string   `json:"callerDeviceId"`
	CallerDisplayName string   `json:"callerDisplayName"`
	CallType          CallType `json:"callType"`
	Ciphertext        string   `json:"ciphertext"`
}

// RejectCallPayload is the inbound wire shape for CALL_REJECTED sent
// BY THE CALLEE to decline a call they received via CALL_INCOMING.
// The server never trusts a client-supplied identity — the declining
// user is the authenticated session, and the call's parties are read
// from the persisted CallSignalingData, not this payload.
type RejectCallPayload struct {
	CallRoomID string `json:"callRoomId"`
}

// RingingAcceptedCallPayload is the inbound wire shape for
// CALL_RINGING_ACCEPTED sent BY THE CALLEE when the ringing UI
// accepts the incoming invite (pre-media). As with CALL_REJECTED /
// CALL_ACCEPT, the accepting user is the authenticated session and
// the call's parties are read from the persisted CallSignalingData —
// never from this payload.
type RingingAcceptedCallPayload struct {
	CallRoomID string `json:"callRoomId"`
}

// CallRoomRef is the minimal `{ callRoomId }` data payload shared by
// CALL_NOTFOUND, the server→caller CALL_REJECTED notification, the
// server→caller CALL_RINGING_ACCEPTED notification, and the DIRECT
// multi-device accept outcomes (call:already:accepted,
// call:accepted:by:another:device, call:already:accepted:by:this:device).
// Deliberately a single field: CALL_NOTFOUND carries no reason
// (access-failure branches collapse to the same shape so callee/call
// existence cannot be probed), and the other notifications need only
// the room id for the client to correlate.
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

// CallAcceptedData is the `data` payload of the CALL_ACCEPTED event.
// Emitted to the caller's initiating device and to the accepting
// callee socket. Ciphertext and CallerDeviceID are set ONLY on the
// callee-side EmitLocal (ciphertext looked up from
// CallSignalingData.Envelopes by the accepting session's deviceId;
// callerDeviceId taken from CallSignalingData.CallerDeviceID); the
// caller-side RouteToDevice leaves both empty so omitempty keeps
// them off the wire.
type CallAcceptedData struct {
	CallRoomID     string             `json:"callRoomId"`
	Config         CallAcceptedConfig `json:"config"`
	Ciphertext     string             `json:"ciphertext,omitempty"`
	CallerDeviceID string             `json:"callerDeviceId,omitempty"`
}

// JoinWithWebRTCPayload is the inbound wire shape for
// CALL_JOIN_WITH_WEBRTC. No direction field — the handler always
// creates both send and recv transports.
type JoinWithWebRTCPayload struct {
	CallRoomID string `json:"callRoomId"`
}

// CallDirection is the WebRTC transport direction used on the media
// service CreateWebRtcTransport RPC. Closed enum, LOWER case:
// send | recv (NOT the uppercase convention used by CallType).
type CallDirection string

const (
	CallDirectionSend CallDirection = "send"
	CallDirectionRecv CallDirection = "recv"
)

// IsValid reports whether d is one of the known directions.
func (d CallDirection) IsValid() bool {
	return d == CallDirectionSend || d == CallDirectionRecv
}

// ConnectWebRtcTransportItem is one transport entry in a
// CALL_CONNECT_WEBRTC request. The client connects send and recv in a
// single event; each item carries the DTLS parameters generated locally
// for that transport. DtlsParameters is opaque JSON the gateway
// forwards to the media service unchanged (never parsed, never logged).
type ConnectWebRtcTransportItem struct {
	TransportID    string `json:"transportId"`
	DtlsParameters string `json:"dtlsParameters"`
}

// ConnectWebRtcPayload is the inbound wire shape for
// CALL_CONNECT_WEBRTC — the second WebRTC handshake step. Exactly two
// transports (send + recv) are expected; the handler connects them
// concurrently via two ConnectWebRtcTransport RPCs.
type ConnectWebRtcPayload struct {
	CallRoomID string                       `json:"callRoomId"`
	Transports []ConnectWebRtcTransportItem `json:"transports"`
}

// RequiredConnectWebRtcTransportCount is the fixed number of transports
// a CALL_CONNECT_WEBRTC payload must carry (send + recv).
const RequiredConnectWebRtcTransportCount = 2

// CallConnectWebRtcTransportResult is one per-transport outcome in the
// CALL_CONNECT_WEBRTC_ACK. Connected is forwarded verbatim from that
// transport's ConnectWebRtcTransport response — a false value is passed
// through (NOT translated to an error); the client decides how to
// handle it.
type CallConnectWebRtcTransportResult struct {
	TransportID string `json:"transportId"`
	Connected   bool   `json:"connected"`
}

// CallConnectWebRtcAckData is the `data` payload of the
// CALL_CONNECT_WEBRTC_ACK event, emitted to the requesting socket only.
// Transports mirrors the inbound order, one Connected flag per
// transportId.
type CallConnectWebRtcAckData struct {
	Transports []CallConnectWebRtcTransportResult `json:"transports"`
}

// RestartIcePayload is the inbound wire shape for CALL_RESTART_ICE —
// refresh ICE on one existing transport after a short disconnect.
// TransportID is a mediasoup id (not UUIDv7); only non-empty is checked.
type RestartIcePayload struct {
	CallRoomID  string `json:"callRoomId"`
	TransportID string `json:"transportId"`
}

// RestartIceAckData is the `data` payload of CALL_RESTART_ICE_ACK,
// emitted to the requesting socket only. IceParameters is opaque JSON
// forwarded from media (never parsed, never logged) and omitted when
// Success is false.
type RestartIceAckData struct {
	Success       bool   `json:"success"`
	CallRoomID    string `json:"callRoomId"`
	TransportID   string `json:"transportId"`
	IceParameters string `json:"iceParameters,omitempty"`
}

// PeerConnectionQuality is the uplink-quality discriminator on
// CALL_PEER_CONNECTION_QUALITY. Closed enum, lowercase on the wire:
// poor | good. Distinct from envelope status and from room CallStatus.
type PeerConnectionQuality string

const (
	PeerConnectionQualityPoor PeerConnectionQuality = "poor"
	PeerConnectionQualityGood PeerConnectionQuality = "good"
)

// PeerConnectionQualityData is the `data` payload of the outbound-only
// CALL_PEER_CONNECTION_QUALITY event. DeviceID is the peer whose video
// uplink changed (from the media NATS envelope), not the recipient.
type PeerConnectionQualityData struct {
	CallRoomID string                `json:"callRoomId"`
	DeviceID   string                `json:"deviceId"`
	Status     PeerConnectionQuality `json:"status"`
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

// ConsumePayload is the inbound wire shape for CALL_CONSUME — a
// participant subscribes to another participant's producer. There is
// NO kind field: the producer's kind determines the consumer's kind.
// RtpCapabilities is the consumer's opaque JSON capabilities, forwarded
// to the media service unchanged (never parsed, never logged).
type ConsumePayload struct {
	ProducerID      string `json:"producerId"`
	CallRoomID      string `json:"callRoomId"`
	RtpCapabilities string `json:"rtpCapabilities"`
}

// SetPreferredLayersPayload is the inbound wire shape for
// CALL_SET_PREFERRED_LAYERS — a participant caps preferred spatial
// (and optional temporal) layer on an existing mediasoup consumer.
//
// SpatialLayer is *int32 so a MISSING JSON key is distinguishable from
// a legitimate 0 (low RID). TemporalLayer is optional: omit means do
// not send the proto field; 0 is a valid temporal index when present.
type SetPreferredLayersPayload struct {
	CallRoomID    string `json:"callRoomId"`
	ConsumerID    string `json:"consumerId"`
	SpatialLayer  *int32 `json:"spatialLayer"`
	TemporalLayer *int32 `json:"temporalLayer,omitempty"`
}

// CallSetPreferredLayersAckData is the `data` payload of
// CALL_SET_PREFERRED_LAYERS_ACK, emitted to the requesting socket only.
// Proto3 ack TemporalLayer is 0 when the media service omitted temporal
// (same limitation as media-service Phase 2) — clients that omitted
// temporalLayer on the request should not treat ack 0 as “pinned to
// temporal 0”.
type CallSetPreferredLayersAckData struct {
	Success       bool  `json:"success"`
	SpatialLayer  int32 `json:"spatialLayer"`
	TemporalLayer int32 `json:"temporalLayer"`
}

// EndCallPayload is the inbound wire shape for CALL_LEAVED — a
// participant leaves the call. (The DTO is named "end" per the wire
// spec even though the inbound event is "leaved".)
type EndCallPayload struct {
	CallRoomID string `json:"callRoomId"`
}

// ReconnectedCallPayload is the inbound wire shape for CALL_RECONNECTED
// — a participant announcing mid-call reconnection. Only callRoomId is
// required; the reconnecting user/device come from the authenticated
// session, and fan-out targets come from call:members.
type ReconnectedCallPayload struct {
	CallRoomID string `json:"callRoomId"`
}

// CallEndedData is the `data` payload of the CALL_ENDED event,
// broadcast to the whole call room (INCLUDING the leaver, whose client
// needs it to tear down its call UI). Carries the room and the user who
// left.
type CallEndedData struct {
	CallRoomID string `json:"callRoomId"`
	UserID     string `json:"userId"`
}

// MuteTogglePayload is the inbound wire shape for CALL_MUTE_TOGGLE —
// a single event that mutes OR unmutes a producer based on Muted.
// Muted is a pointer so a missing field is distinguishable from
// false (required; absence → BAD_REQUEST). Kind is optional: empty /
// omitted defaults to audio so published clients that do not send it
// keep working. On success the requesting socket gets
// CALL_MUTE_TOGGLE_ACK { callRoomId, muted }; other members are
// notified with CALL_MUTED or CALL_UNMUTED including kind.
type MuteTogglePayload struct {
	ProducerID string    `json:"producerId"`
	CallRoomID string    `json:"callRoomId"`
	Muted      *bool     `json:"muted"`
	Kind       MediaKind `json:"kind"`
}

// ResolvedKind returns the media kind this toggle applies to. Empty
// or whitespace-only Kind maps to audio (backward compatible).
func (p MuteTogglePayload) ResolvedKind() MediaKind {
	k := MediaKind(strings.TrimSpace(string(p.Kind)))
	if k == "" {
		return MediaKindAudio
	}
	return k
}

// MuteToggleAckData is the `data` payload of the CALL_MUTE_TOGGLE_ACK
// event, emitted to the requesting socket only so it can confirm the
// media mute/unmute completed. Muted echoes the inbound flag (true =
// muted, false = unmuted).
type MuteToggleAckData struct {
	CallRoomID string `json:"callRoomId"`
	Muted      bool   `json:"muted"`
}

// MuteNotifyData is the `data` payload of CALL_MUTED / CALL_UNMUTED,
// fanned out to every other call member. DeviceID is the peer who
// toggled (the sender), not the recipient. Kind is audio or video.
type MuteNotifyData struct {
	CallRoomID string    `json:"callRoomId"`
	DeviceID   string    `json:"deviceId"`
	Kind       MediaKind `json:"kind"`
}

// CallStatusPayload is the inbound wire shape for CALL_STATUS — a
// party of the call reads the room's current state. callRoomId is the
// only input; the asking user comes from the authenticated session.
type CallStatusPayload struct {
	CallRoomID string `json:"callRoomId"`
}

// CallStatusAckData is the `data` payload of the CALL_STATUS_ACK
// event, emitted to the requesting socket only. It is a projection of
// the persisted CallSignalingData, deliberately narrower than the
// stored record: CallerDeviceID and Envelopes are withheld because the
// envelopes are per-device E2EE blobs the asker may have no claim to,
// and the device id is routing detail no client needs to read back.
type CallStatusAckData struct {
	CallType CallType   `json:"callType"`
	ChatType ChatType   `json:"chatType"`
	Status   CallStatus `json:"status"`
	CallerID string     `json:"callerId"`
	CalleeID string     `json:"calleeId"`
}

// GetProducersPayload is the inbound wire shape for CALL_GET_PRODUCERS
// — a participant (typically a mid-call joiner) polls for the producers
// already published in the call room.
type GetProducersPayload struct {
	CallRoomID string `json:"callRoomId"`
}

// CallProducerInfo mirrors one media-service ProducerInfo entry. PeerID
// is forwarded verbatim from the media service (a known identity-model
// ambiguity — the gateway does not infer or transform it).
type CallProducerInfo struct {
	ProducerID string    `json:"producerId"`
	PeerID     string    `json:"peerId"`
	Kind       MediaKind `json:"kind"`
}

// CallGetProducersAckData is the `data` payload of the
// CALL_GET_PRODUCERS_ACK event, emitted to the requesting socket only.
// An empty Producers slice is a valid success (no one has produced yet)
// — it is serialised as `[]`, never null, and never treated as an
// error.
type CallGetProducersAckData struct {
	Producers []CallProducerInfo `json:"producers"`
}

// CallConsumeAckData is the `data` payload of the CALL_CONSUME_ACK
// event, emitted to the requesting socket only (per-consumer — there is
// NO room broadcast). It mirrors the media service's Consume response
// verbatim so the client has everything (consumer id, producer id,
// kind, rtpParameters) to construct its mediasoup consumer. Error is
// always empty here (a populated error short-circuits to
// INTERNAL_SERVER_ERROR upstream); it is carried only to forward the
// response shape unchanged.
type CallConsumeAckData struct {
	ID            string    `json:"id"`
	ProducerID    string    `json:"producerId"`
	Kind          MediaKind `json:"kind"`
	RtpParameters string    `json:"rtpParameters"`
	Error         string    `json:"error,omitempty"`
}

// CallWebRtcTransportInfo is one transport descriptor nested under
// JoinWithWebRTCAckData.sendTransport / recvTransport. The parent key
// already distinguishes send vs recv, so there is no direction field.
type CallWebRtcTransportInfo struct {
	ID             string `json:"id"`
	IceParameters  string `json:"iceParameters"`
	IceCandidates  string `json:"iceCandidates"`
	DtlsParameters string `json:"dtlsParameters"`
}

// JoinWithWebRTCAckData is the `data` payload of the
// CALL_JOIN_WITH_WEBRTC_ACK event, emitted to the joining socket only.
// ExistingProducers reuses CallProducerInfo (producerId, peerId, kind)
// — the same shape as CALL_GET_PRODUCERS_ACK — so a reconnecting
// client can CALL_CONSUME without a separate poll. An empty slice
// serialises as `[]`, never null.
type JoinWithWebRTCAckData struct {
	CallRoomID            string                  `json:"callRoomId"`
	RouterRtpCapabilities string                  `json:"routerRtpCapabilities"`
	SendTransport         CallWebRtcTransportInfo `json:"sendTransport"`
	RecvTransport         CallWebRtcTransportInfo `json:"recvTransport"`
	ExistingProducers     []CallProducerInfo      `json:"existingProducers"`
}
