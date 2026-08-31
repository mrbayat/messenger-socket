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
	"strings"

	"socket-gateway-service/internal/domain/call"
	domainuuid "socket-gateway-service/internal/domain/uuid"
)

// Service is the canonical call.ConnectWebRtcValidator implementation.
// Stateless; safe for concurrent use.
type Service struct{}

// NewService constructs the validator.
func NewService() *Service { return &Service{} }

// Validate checks the required fields of a CALL_CONNECT_WEBRTC payload.
// callRoomId is generated server-side as UUIDv7 (RFC 9562); anything
// else is a structural reject. Exactly two transports (send + recv)
// are required; each must carry a non-empty transportId and
// dtlsParameters, and the transportIds must be distinct.
//
// All violations are composed via errors.Join so server-side
// diagnostics see every field error at once.
func (*Service) Validate(p call.ConnectWebRtcPayload) error {
	var errs []error

	callRoomID := strings.TrimSpace(p.CallRoomID)
	if callRoomID == "" {
		errs = append(errs, errors.New("callRoomId: required"))
	} else if !domainuuid.IsValidV7(callRoomID) {
		errs = append(errs, fmt.Errorf("callRoomId: must be a valid uuidv7 (got %q)", p.CallRoomID))
	}

	if len(p.Transports) != call.RequiredConnectWebRtcTransportCount {
		errs = append(errs, fmt.Errorf("transports: must contain exactly %d items", call.RequiredConnectWebRtcTransportCount))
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
		if strings.TrimSpace(t.DtlsParameters) == "" {
			errs = append(errs, fmt.Errorf("transports[%d].dtlsParameters: required", i))
		}
	}
	return errors.Join(errs...)
}

// Compile-time assertion that Service satisfies the domain interface.
var _ call.ConnectWebRtcValidator = (*Service)(nil)
