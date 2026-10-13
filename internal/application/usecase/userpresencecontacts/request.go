package userpresencecontacts

import (
	"errors"
	"fmt"

	"socket-gateway-service/internal/domain/validate"
)

// MaxUserIDs caps how many users one request may ask about.
const MaxUserIDs = 20

// Request is the use case's strongly-typed input. The Socket.IO
// handler decodes the inbound JSON payload into this shape.
//
// "DTO-shaped" types live with the use case (application layer)
// rather than under interfaces/socketio/dto, because Onion forbids
// application code from depending on the interfaces layer.
type Request struct {
	UserIDs []string `json:"userIds"`
}

// Validate is the structural check of the request. The error is
// server-side only.
func (r Request) Validate() error {
	if len(r.UserIDs) == 0 {
		return errors.New("userIds: required and must be a non-empty array")
	}

	var errs []error
	if len(r.UserIDs) > MaxUserIDs {
		errs = append(errs, fmt.Errorf("userIds: count exceeds maximum of %d", MaxUserIDs))
	}
	for i, id := range r.UserIDs {
		errs = append(errs, validate.UUIDv7(fmt.Sprintf("userIds[%d]", i), id))
	}
	return errors.Join(errs...)
}
