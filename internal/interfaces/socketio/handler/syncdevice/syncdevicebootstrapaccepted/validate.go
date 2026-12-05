package syncdevicebootstrapaccepted

import (
	"errors"
	"math"
	"strings"

	"socket-gateway-service/internal/domain/validate"
)

// validate is the structural check of the inbound accept. The error is
// server-side only.
func (p acceptedPayload) validate() error {
	errs := []error{
		validate.UUIDv7("sessionId", strings.TrimSpace(p.SessionID)),
		validate.Required("targetDeviceId", strings.TrimSpace(p.TargetDeviceID)),
	}
	if p.ChatsCount == nil {
		errs = append(errs, errors.New("chatsCount: required"))
	} else if *p.ChatsCount < 0 {
		errs = append(errs, errors.New("chatsCount: must be non-negative"))
	} else if int64(*p.ChatsCount) > math.MaxInt32 {
		errs = append(errs, errors.New("chatsCount: exceeds int32"))
	}
	return errors.Join(errs...)
}
