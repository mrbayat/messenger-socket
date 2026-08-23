package userpresencecontacts

// Request is the use case's strongly-typed input. The Socket.IO
// handler decodes the inbound JSON payload into this shape.
//
// "DTO-shaped" types live with the use case (application layer)
// rather than under interfaces/socketio/dto, because Onion forbids
// application code from depending on the interfaces layer.
type Request struct {
	UserIDs []string `json:"userIds"`
}
