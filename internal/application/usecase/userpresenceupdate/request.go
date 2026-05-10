package userpresenceupdate

import "github.com/matfa/api-gateway-websocket/internal/domain/presence"

// Request is the use case's strongly-typed input. The Socket.IO
// handler decodes the inbound JSON payload into this shape; the use
// case Validate-s it before any I/O.
//
// "DTO-shaped" types live with the use case (application layer)
// rather than under interfaces/socketio/dto, because Onion forbids
// application code from depending on the interfaces layer.
type Request struct {
	UserID string `json:"userId"`
}

// Validate enforces the inbound shape. Returns presence-domain
// sentinels so the handler / use case can branch on them via
// errors.Is.
func (r Request) Validate() error {
	if r.UserID == "" {
		return presence.ErrEmptyUserID
	}
	return nil
}
