package keys

import "strconv"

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

// BootstrapAllow builds the cache key signalling that a device has
// PERMISSION to start a bootstrap. Format:
//
//	sync:device:bootstrap:allow:{deviceId}
//
// Written by the secure-QR pairing flow (CompleteSecureQRUseCase) with a
// 2-hour TTL once the device is authorized. This gateway only CHECKS its
// existence (read-only EXISTS — never reads the value, never touches the
// TTL) to gate StartBootstrap: absence ⇒ bootstrap not permitted.
func BootstrapAllow(deviceID string) string {
	return "sync:device:bootstrap:allow:" + deviceID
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

// BootstrapBatch builds the cache key holding one persisted transfer batch
// (its conversations payload) for a bootstrap session. Format:
//
//	sync:device:bootstrap:batches:{sessionId}:{batchIndex}
//
// Written ("persist first") before the batch is relayed to the web client,
// with a 2-hour TTL. Keyed by sessionId + batchIndex so a retried batch
// overwrites its own slot idempotently (same index → same key → no
// duplication). Gateway-internal; owned by devicebootstrap.Service.
func BootstrapBatch(sessionID string, batchIndex int) string {
	return "sync:device:bootstrap:batches:" + sessionID + ":" + strconv.Itoa(batchIndex)
}

// BootstrapDataAcked builds the cache key holding the SET of batchIndex
// values the WEB client has acknowledged delivery of (via
// sync:device:bootstrap:data:ack), scoped per session. Format:
//
//	sync:device:bootstrap:data:acked:{sessionId}
//
// A Redis SET (SADD, member = batchIndex as a decimal string). SADD's
// natural idempotency gives a race-safe check-and-add: a member newly
// added returns 1, an already-present one returns 0. Carries a 2-hour TTL
// (refreshed on each ack) so it expires alongside the bootstrap session.
// Gateway-internal; owned by devicebootstrap.Service.
func BootstrapDataAcked(sessionID string) string {
	return "sync:device:bootstrap:data:acked:" + sessionID
}
