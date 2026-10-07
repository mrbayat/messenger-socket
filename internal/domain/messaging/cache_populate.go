package messaging

// CachePopulateEnvelope is the Kafka envelope shape for cache-warmup
// requests emitted by the gateway's IDENTIFY bootstrap. The cache-
// bootstrap service marshals this struct and publishes the bytes
// directly to Kafka via the synchronous publisher, so the wire shape
// on the topic IS this struct.
//
// Generic by design — same envelope shape works for any
// cache-populate topic (TopicUserContactsPopulate,
// TopicUserBlockingEvents, TopicUserAccountPopulate). Only the Action
// discriminator and the embedded data vary. For caches whose populate
// input is just a userId (today: every targeted cache), the Data field carries
// CachePopulateUserData. A future cache whose populate input needs
// richer parameters (e.g., a profile version, a group id) introduces
// its own data struct then.
//
// JSON tags use lowerCamelCase to match the cross-service contract
// every other Kafka envelope in this codebase uses.
type CachePopulateEnvelope struct {
	ID     string                `json:"id"`
	Action string                `json:"action"`
	Data   CachePopulateUserData `json:"data"`
}

// CachePopulateUserData is the data block for the user-scoped
// cache-populate envelopes. UserID is the only field today; the
// owning service has everything else it needs to rebuild the cache
// (the source of truth is its own database, not this envelope).
type CachePopulateUserData struct {
	UserID string `json:"userId"`
}
