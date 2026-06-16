package keys

// Device bootstrap-sync cache keys.

// BootstrapSession builds the cache key holding a web client's
// bootstrap-session state. Format:
//
//	sync:device:bootstrap:session:{deviceId}
//
// Keyed by the bootstrapping device (one in-flight bootstrap session
// per device) so reconnects/retries from the SAME device resolve to
// the SAME key — the basis for the idempotency guarantee. The value
// is the JSON-encoded devicebootstrap.Session; written atomically via
// SET NX EX 7200 (2-hour TTL) and owned by devicebootstrap.Service.
//
// Gateway-internal and ephemeral — NOT a cross-service contract; it
// can evolve without coordination until Phase 2 freezes it.
func BootstrapSession(deviceID string) string {
	return "sync:device:bootstrap:session:" + deviceID
}

// BootstrapRequestedDevices builds the cache key holding the SET of
// device ids that have requested a bootstrap, scoped per user. Format:
//
//	sync:device:bootstrap:requested_devices:{userId}
//
// A Redis SET (SADD on every successful request_bootstrap), keyed by
// userId so a future phase can answer "which of this user's devices
// requested a bootstrap?" in one SMEMBERS. SADD is naturally
// idempotent, preserving the per-device idempotency guarantee. Shares
// the bootstrap session's 2-hour TTL (refreshed on each request) so the
// two keys expire together. Gateway-internal; owned by
// devicebootstrap.Service.
func BootstrapRequestedDevices(userID string) string {
	return "sync:device:bootstrap:requested_devices:" + userID
}
