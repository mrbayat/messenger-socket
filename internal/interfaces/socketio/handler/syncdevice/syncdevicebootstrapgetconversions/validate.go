package syncdevicebootstrapgetconversions

import (
	"errors"
	"math"
	"strings"

	"socket-gateway-service/internal/domain/validate"
)

// validate is the structural check of the inbound request. The error is
// server-side only.
func (p getConversionsPayload) validate() error {
	errs := []error{validate.UUIDv7("sessionId", strings.TrimSpace(p.SessionID))}
	if p.BatchIndex == nil {
		errs = append(errs, errors.New("batchIndex: required"))
	} else if *p.BatchIndex < 0 {
		errs = append(errs, errors.New("batchIndex: must be non-negative"))
	} else if int64(*p.BatchIndex) > math.MaxInt32 {
		errs = append(errs, errors.New("batchIndex: exceeds int32"))
	}
	return errors.Join(errs...)
}
