package call

import (
	"errors"
	"fmt"
	"strings"

	domainciphertext "socket-gateway-service/internal/domain/ciphertext"
	"socket-gateway-service/internal/domain/validate"
)

// Structural validation of the inbound call payloads. Each Validate is
// pure (no ctx, no I/O) and returns nil or every violation joined with
// errors.Join. The error text is server-side only; handlers answer a
// non-nil result with a categorical BAD_REQUEST.
//
// IDs are checked after strings.TrimSpace because the call handlers
// trim them before use.

func validateCallRoomID(id string) error {
	return validate.UUIDv7("callRoomId", strings.TrimSpace(id))
}

func requiredTrimmed(field, value string) error {
	return validate.Required(field, strings.TrimSpace(value))
}

func (p StartCallPayload) Validate() error {
	errs := []error{validate.UUIDv7("calleeId", strings.TrimSpace(p.CalleeID))}

	if p.CallType == "" {
		errs = append(errs, errors.New("callType: required"))
	} else if !p.CallType.IsValid() {
		errs = append(errs, errors.New("callType: invalid-enum"))
	}
	if p.ChatType == "" {
		errs = append(errs, errors.New("chatType: required"))
	} else if !p.ChatType.IsValid() {
		errs = append(errs, errors.New("chatType: invalid-enum"))
	}
	errs = append(errs, validateCallStartEnvelopes(p.Envelopes))

	return errors.Join(errs...)
}

func validateCallStartEnvelopes(envelopes []CallStartEnvelope) error {
	if len(envelopes) < MinEnvelopesPerCallStart {
		return errors.New("envelopes: required and must be non-empty")
	}

	var errs []error
	if len(envelopes) > MaxEnvelopesPerCallStart {
		errs = append(errs, fmt.Errorf("envelopes: count exceeds maximum of %d", MaxEnvelopesPerCallStart))
	}

	for i, e := range envelopes {
		field := fmt.Sprintf("envelopes[%d].receiverDeviceID", i)
		deviceID := strings.TrimSpace(e.ReceiverDeviceID)
		if err := validate.UUIDv7(field, deviceID); err != nil {
			errs = append(errs, err)
		} else if len(deviceID) > MaxCallStartReceiverDeviceIDLen {
			errs = append(errs, fmt.Errorf("%s: exceeds maximum length of %d", field, MaxCallStartReceiverDeviceIDLen))
		}
		errs = append(errs, validate.Field(fmt.Sprintf("envelopes[%d].ciphertext", i), domainciphertext.Validate(e.Ciphertext)))
	}

	return errors.Join(errs...)
}

func (p RejectCallPayload) Validate() error { return validateCallRoomID(p.CallRoomID) }

func (p RingingAcceptedCallPayload) Validate() error { return validateCallRoomID(p.CallRoomID) }

func (p AcceptCallPayload) Validate() error { return validateCallRoomID(p.CallRoomID) }

func (p JoinWithWebRTCPayload) Validate() error { return validateCallRoomID(p.CallRoomID) }

func (p GetProducersPayload) Validate() error { return validateCallRoomID(p.CallRoomID) }

func (p CallStatusPayload) Validate() error { return validateCallRoomID(p.CallRoomID) }

func (p ReconnectedCallPayload) Validate() error { return validateCallRoomID(p.CallRoomID) }

func (p EndCallPayload) Validate() error { return validateCallRoomID(p.CallRoomID) }

func (p ConnectWebRtcPayload) Validate() error {
	errs := []error{validateCallRoomID(p.CallRoomID)}

	if len(p.Transports) != RequiredConnectWebRtcTransportCount {
		errs = append(errs, fmt.Errorf("transports: must contain exactly %d items", RequiredConnectWebRtcTransportCount))
	}
	seen := make(map[string]struct{}, len(p.Transports))
	for i, t := range p.Transports {
		transportID := strings.TrimSpace(t.TransportID)
		if transportID == "" {
			errs = append(errs, fmt.Errorf("transports[%d].transportId: required", i))
		} else if _, dup := seen[transportID]; dup {
			errs = append(errs, fmt.Errorf("transports[%d].transportId: duplicate", i))
		} else {
			seen[transportID] = struct{}{}
		}
		errs = append(errs, requiredTrimmed(fmt.Sprintf("transports[%d].dtlsParameters", i), t.DtlsParameters))
	}

	return errors.Join(errs...)
}

func (p RestartIcePayload) Validate() error {
	return errors.Join(
		validateCallRoomID(p.CallRoomID),
		requiredTrimmed("transportId", p.TransportID),
	)
}

func (p ProducePayload) Validate() error {
	errs := []error{
		requiredTrimmed("transportId", p.TransportID),
		validateCallRoomID(p.CallRoomID),
	}
	if p.Kind == "" {
		errs = append(errs, errors.New("kind: required"))
	} else if !p.Kind.IsValid() {
		errs = append(errs, errors.New("kind: invalid-enum"))
	}
	errs = append(errs, requiredTrimmed("rtpParameters", p.RtpParameters))

	return errors.Join(errs...)
}

func (p ConsumePayload) Validate() error {
	return errors.Join(
		requiredTrimmed("producerId", p.ProducerID),
		validateCallRoomID(p.CallRoomID),
		requiredTrimmed("rtpCapabilities", p.RtpCapabilities),
	)
}

func (p SetPreferredLayersPayload) Validate() error {
	errs := []error{
		validateCallRoomID(p.CallRoomID),
		requiredTrimmed("consumerId", p.ConsumerID),
	}
	if p.SpatialLayer == nil {
		errs = append(errs, errors.New("spatialLayer: required"))
	}

	return errors.Join(errs...)
}

func (p MuteTogglePayload) Validate() error {
	errs := []error{
		requiredTrimmed("producerId", p.ProducerID),
		validateCallRoomID(p.CallRoomID),
	}
	if p.Muted == nil {
		errs = append(errs, errors.New("muted: required"))
	}
	if kind := MediaKind(strings.TrimSpace(string(p.Kind))); kind != "" && !kind.IsValid() {
		errs = append(errs, errors.New("kind: invalid-enum"))
	}

	return errors.Join(errs...)
}
