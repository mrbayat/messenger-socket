package routing

import "time"

// MissReason categorises why a real-time delivery did not reach a live
// socket. Every non-delivery is reported (never silently dropped) so the
// out-of-scope durable/offline path can recover it.
type MissReason string

const (
	// MissNoConnection: the recipient had no online session at resolve time.
	MissNoConnection MissReason = "no_connection"
	// MissSocketGone: a session was resolved but the socket was absent at
	// local dispatch (raced a disconnect / stale cache).
	MissSocketGone MissReason = "socket_gone"
	// MissInboxOverflow: shed under node-inbox backpressure.
	MissInboxOverflow MissReason = "inbox_overflow"
	// MissPublishFailed: the destination node inbox could not be published
	// to, incl. zero subscribers during a resubscribe gap.
	MissPublishFailed MissReason = "publish_failed"
	// MissRegistryUnavailable: the registry was unreachable during resolve.
	MissRegistryUnavailable MissReason = "registry_unavailable"
)

// DeliveryMiss is the hand-off record to the durable path. It is deliberately
// identity-scoped (not socket-scoped) so the durable path can decide on
// store-and-forward / push without transport detail.
type DeliveryMiss struct {
	MessageID  string
	UserID     UserID
	DeviceID   DeviceID
	Reason     MissReason
	ObservedAt time.Time
	TraceID    string
}

// DeliveryOutcome is the result of a routing attempt.
type DeliveryOutcome struct {
	// Published counts (nodeId,shard) inbox publishes that reported at least
	// one subscriber.
	Published int
	// Targets is the number of resolved live sessions the message was aimed
	// at.
	Targets int
	// Misses lists every reported non-delivery.
	Misses []DeliveryMiss
}
