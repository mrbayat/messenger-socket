package config

import "time"

// GroupMessagingConfig holds app-level group-messaging knobs (not the
// gRPC dial settings under GRPC.GroupMessaging).
type GroupMessagingConfig struct {
	// MaxSyncGroups caps distinct groups in a single group:sync request.
	MaxSyncGroups int
	// SyncStreamTimeout bounds one SyncGroups gRPC server stream,
	// independent of the unary grpc.group_messaging.timeout.
	SyncStreamTimeout time.Duration
	// MaxConcurrentSyncsPerSocket caps simultaneous group:sync streams
	// per connected socket.
	MaxConcurrentSyncsPerSocket int
}
