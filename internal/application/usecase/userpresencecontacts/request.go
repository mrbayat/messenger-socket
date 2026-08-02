package userpresencecontacts

import (
	"errors"
	"fmt"

	"github.com/google/uuid"

	"socket-gateway-service/internal/domain/presence"
)

// MaxUserIDs is the hard ceiling on inbound userIds for
// user:presence:contacts. Keeps a single ResolveMany call bounded.
const MaxUserIDs = 20

// Validation sentinels for the inbound payload. The use case treats
// any non-nil Validate error as BAD_REQUEST; the specific value is
// observability-only today.
var (
	ErrEmptyUserIDs   = errors.New("userpresencecontacts: userIds required (non-empty)")
	ErrTooManyUserIDs = fmt.Errorf("userpresencecontacts: userIds: too many (max %d)", MaxUserIDs)
	ErrInvalidUserID  = errors.New("userpresencecontacts: userId must be a UUIDv7")
)

// Request is the use case's strongly-typed input. The Socket.IO
// handler decodes the inbound JSON payload into this shape; the use
// case Validate-s it before any I/O.
//
// "DTO-shaped" types live with the use case (application layer)
// rather than under interfaces/socketio/dto, because Onion forbids
// application code from depending on the interfaces layer.
type Request struct {
	UserIDs []string `json:"userIds"`
}

// Validate enforces the inbound shape:
//   - userIds must be non-empty
//   - len(userIds) ≤ MaxUserIDs (20)
//   - every entry must be a non-empty UUIDv7
func (r Request) Validate() error {
	switch {
	case len(r.UserIDs) == 0:
		return ErrEmptyUserIDs
	case len(r.UserIDs) > MaxUserIDs:
		return ErrTooManyUserIDs
	}
	for _, id := range r.UserIDs {
		if id == "" {
			return presence.ErrEmptyUserID
		}
		if !isValidUUIDv7(id) {
			return ErrInvalidUserID
		}
	}
	return nil
}

// isValidUUIDv7 reports whether s parses as a UUID whose version is 7.
// Same check used at connect-time session identity validation.
func isValidUUIDv7(s string) bool {
	parsed, err := uuid.Parse(s)
	return err == nil && parsed.Version() == 7
}
