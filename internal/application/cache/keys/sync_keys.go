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
