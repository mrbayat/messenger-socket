// Package callconnectwebrtcvalidator is the application-layer
// structural validator for the inbound CALL_CONNECT_WEBRTC payload.
// Pure function wrapped in a struct so DI can register it; no business
// services, no I/O, no infrastructure imports.
//
// Wire contract: the handler translates a non-nil returned error into
// a categorical BAD_REQUEST socket event. The error's text is for
// server-side observability only and is NEVER placed on the wire.
//
// Note: dtlsParameters is validated only as a non-empty string. The
// gateway is a forwarder — DTLS structure/format is the media
// service's concern, not the gateway's.
package callconnectwebrtcvalidator

import (
	"errors"
	"fmt"

	"socket-gateway-service/internal/domain/call"
)

// Service is the canonical call.ConnectWebRtcValidator implementation.
// Stateless; safe for concurrent use.
type Service struct{}

// NewService constructs the validator.
func NewService() *Service { return &Service{} }

// Validate checks the required fields of a CALL_CONNECT_WEBRTC payload.
// Exactly two transports (send + recv) are required; each must carry a
// non-empty transportId and dtlsParameters, and the transportIds must
// be distinct.
func (*Service) Validate(p call.ConnectWebRtcPayload) error {
	var errs []error
	if p.CallRoomID == "" {
		errs = append(errs, errors.New("callRoomId: required"))
	}
	if len(p.Transports) != call.RequiredConnectWebRtcTransportCount {
		errs = append(errs, fmt.Errorf("transports: must contain exactly %d items", call.RequiredConnectWebRtcTransportCount))
	}
	seen := make(map[string]struct{}, len(p.Transports))
	for i, t := range p.Transports {
		if t.TransportID == "" {
			errs = append(errs, fmt.Errorf("transports[%d].transportId: required", i))
		} else if _, dup := seen[t.TransportID]; dup {
			errs = append(errs, fmt.Errorf("transports[%d].transportId: duplicate", i))
		} else {
			seen[t.TransportID] = struct{}{}
		}
		if t.DtlsParameters == "" {
			errs = append(errs, fmt.Errorf("transports[%d].dtlsParameters: required", i))
		}
	}
	return errors.Join(errs...)
}

// Compile-time assertion that Service satisfies the domain interface.
var _ call.ConnectWebRtcValidator = (*Service)(nil)
