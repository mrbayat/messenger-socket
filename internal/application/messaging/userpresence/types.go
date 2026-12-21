package userpresence

import "socket-gateway-service/internal/domain/messaging"

// UserPresenceSubject is the NATS subject this handler consumes.
// Injected from NATS_SUBJECT_USER_PRESENCE so the package never
// imports config.
type UserPresenceSubject string

// presenceUpdateData is the wire-side `data` block carried inside
// the canonical {event, status, data} envelope (built via
// response.Success in the handler) for PRESENCE_UPDATE.
//
// Field order matches the cross-team spec — userId first, status
// second, lastSeenAt third. JSON tags lowerCamelCase per project
// convention.
//
// Deliberately a SEPARATE type from messaging.UserPresenceEventData
// even though the fields happen to be identical today: the inbound
// producer payload contract and the outbound socket payload contract
// (to client subscribers) are independent contracts that may diverge
// (e.g., a future "lastSeenAt redaction by privacy" feature would
// change only the outbound shape). Keep them decoupled at the type
// level.
type presenceUpdateData struct {
	UserID     string                   `json:"userId"`
	Status     messaging.PresenceStatus `json:"status"`
	LastSeenAt int64                    `json:"lastSeenAt"`
}
