// Package devicebootstrap is the application-layer owner of
// device bootstrap-sync SESSION STATE (Bootstrap Sync — Phase 1).
//
// Responsibility: given a bootstrapping (web) device, resolve the
// user's primary device and create — or idempotently reuse — the
// bootstrap session stored in Redis under
// keys.BootstrapSession(deviceID). Redis is the source of truth.
//
// Phase 1 is INITIALIZATION ONLY: no message syncing, no batch
// transfer, no mobile notification. Those land in Phase 2, which
// extends THIS service (all session-state logic is centralized here so
// the transport handler stays thin).
//
// Idempotency + race-safety: a reconnect/retry from the same device
// must never create a second session. StartBootstrap does a cheap
// read-first, then an atomic SET NX EX on miss; if the atomic create
// loses a race with a concurrent request it re-reads and returns the
// winner's session. Either way the same deviceId yields one session.
//
// Onion: depends only on the application Cache port, the
// AdminOnlineDeviceService (primary-device lookup), and a
// SessionIDGenerator abstraction. No Redis driver or transport types
// cross this boundary.
package devicebootstrap

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	adminonlinedevicesvc "socket-gateway-service/internal/application/service/adminonlinedevice"
	"socket-gateway-service/pkg/logger"
)

// bootstrapSessionTTL is the lifetime applied to every bootstrap
// session key (SET ... EX). 2 hours: long enough to span the whole
// bootstrap lifecycle (Phase 2 batch transfer included) with reconnect
// headroom, short enough that an abandoned session self-reaps.
const bootstrapSessionTTL = 2 * time.Hour

// defaultChatsBatchSize is the fallback chats-per-batch used when the
// injected ChatsBatchSize is non-positive. Mirrors the Load-time default
// for CHATS_BATCH_SIZE; keeps totalBatches' ceiling-division safe even
// if the composition root is bypassed.
const defaultChatsBatchSize = 5

// Bootstrap status values. Phase 1 only ever writes StatusPending;
// the richer states are defined here as the single vocabulary Phase 2
// transitions through.
const (
	StatusPending    = "pending"
	StatusQueued     = "queued"
	StatusInProgress = "in_progress"
	StatusCompleted  = "completed"
	StatusFailed     = "failed"
)

// Primary-device presence values carried in the session +
// bootstrap:started frame.
const (
	PrimaryOnline  = "online"
	PrimaryOffline = "offline"
)

// ChatsBatchSize is the injected, env-sourced number of chats per
// transfer batch (CHATS_BATCH_SIZE). A typed alias — not a bare int — so
// Wire matches it by type and the dependency reads self-documenting at
// the call site. The composition root (provideChatsBatchSize) guarantees
// a positive value, so the ceiling-division in totalBatches never
// divides by zero.
type ChatsBatchSize int

// Session is the bootstrap-session state persisted in Redis (JSON) and
// returned to the caller. lowerCamelCase JSON tags match the gateway's
// wire conventions and let Phase 2 read the same shape back.
//
// ChatsCount is the total number of chats reported by the mobile
// (primary) device at accept time. It is zero at creation (the count is
// unknown until the accept arrives) and is set by AcceptBootstrap from
// the SyncDeviceBootstrapAccepted payload.
//
// TotalBatches is ceil(ChatsCount / ChatsBatchSize) — the number of
// transfer batches the primary device must send. ChatsBatchSize is the
// env-configured chats-per-batch the service used for that division,
// snapshotted onto the session so the value the client is told matches
// the one persisted (and survives a later env change). All three —
// ChatsCount, TotalBatches, ChatsBatchSize — are set together on the
// accept transition and are then available to downstream (Phase 2
// transfer) logic that reads the session back from Redis.
//
// LastDeliveredBatch / LastAckedByWebBatch are the Phase 2 batch-transfer
// progress counters: the index of the last batch the primary delivered
// and the last batch the web client acknowledged. They are NOT carried on
// any inbound event today; they are INITIALIZED to 0 when the session is
// created during sync:device:request_bootstrap and advanced by later
// transfer/ack steps. Persisted on the session so progress survives
// reconnects within the existing TTL.
type Session struct {
	SessionID           string `json:"sessionId"`
	DeviceID            string `json:"deviceId"`
	UserID              string `json:"userId"`
	PrimaryDeviceID     string `json:"primaryDeviceId"`
	Status              string `json:"status"`
	PrimaryStatus       string `json:"primaryStatus"`
	NextBatchIndex      int    `json:"nextBatchIndex"`
	ChatsCount          int    `json:"chatsCount"`
	TotalBatches        int    `json:"totalBatches"`
	ChatsBatchSize      int    `json:"chatsBatchSize"`
	LastDeliveredBatch  int    `json:"lastDeliveredBatch"`
	LastAckedByWebBatch int    `json:"lastAckedByWebBatch"`
	CreatedAt           int64  `json:"createdAt"`
	UpdatedAt           int64  `json:"updatedAt"`
}

// SessionIDGenerator produces the server-owned bootstrap session id.
// Defined here (consumer-side) so the client NEVER supplies a session
// id and the service stays decoupled from the concrete UUID adapter.
type SessionIDGenerator interface {
	NewBootstrapSessionID() string
}

// BootstrapService is the reusable surface for bootstrap-session
// lifecycle. Handlers inject the interface (testable, swappable).
type BootstrapService interface {
	// StartBootstrap creates the bootstrap session for (userID,
	// deviceID) if none exists, or returns the existing one unchanged
	// (idempotent). The returned Session is what the caller echoes to
	// the client. A non-nil error indicates an infrastructure failure
	// (Redis transport, JSON corruption) — never "session already
	// exists", which is a success.
	StartBootstrap(ctx context.Context, userID, deviceID string) (Session, error)

	// AcceptBootstrap transitions the session resolved by targetDeviceID
	// from pending → in_progress, but ONLY when sessionID matches the
	// resolved session AND callerDeviceID is the session's primary
	// device. On the transition write the session's ChatsCount is set to
	// the supplied chatsCount (the mobile client's current chat total),
	// ChatsBatchSize is snapshotted from the service's configured batch
	// size, and TotalBatches is derived as ceil(chatsCount / batchSize).
	// The existing TTL is preserved on write.
	//
	// chatsCount MUST be non-negative; the transport edge validates it,
	// and a negative value here is treated as an unauthorized no-op
	// (defensive parity with the empty-id guards).
	//
	// Returns (session, authorized, err). authorized is true once the
	// caller passes the session-found, sessionId-match, and caller-is-
	// primary checks — the caller uses it to gate the start_transfer
	// emit. A non-pending session is an IDEMPOTENT no-op (no write, so
	// chatsCount is NOT overwritten) but still authorized, so the
	// returned session reflects current state. The rejection paths (no
	// session, sessionId mismatch, non-primary caller, negative
	// chatsCount) return (Session{}, false, nil) and are logged. A
	// non-nil error means an infrastructure failure (Redis transport /
	// JSON) ONLY — never a business signal; the caller logs and swallows.
	AcceptBootstrap(ctx context.Context, sessionID, targetDeviceID, callerDeviceID string, chatsCount int) (Session, bool, error)
}

// keepTTLSetScript overwrites a key's value while PRESERVING its
// existing TTL (server-side Redis SET ... KEEPTTL, Redis 6.0+). The
// EXISTS guard ensures we never resurrect a key that expired between
// the application's read and this write — KEEPTTL on a missing key
// would recreate it with NO expiry, leaking the session forever.
// go-redis/v7 has no KeepTTL constant, so KEEPTTL is applied via this
// script. Returns 1 when written, 0 when the key was already gone.
const keepTTLSetScript = `if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
redis.call('SET', KEYS[1], ARGV[1], 'KEEPTTL')
return 1`

// Service is the canonical BootstrapService. Stateless; safe for
// concurrent use.
type Service struct {
	cache     port.Cache
	primary   adminonlinedevicesvc.AdminOnlineDeviceService
	idgen     SessionIDGenerator
	batchSize int
}

// NewService wires the service from the Cache port, the primary-device
// lookup, the session-id generator, and the chats-per-batch size used to
// derive a session's TotalBatches on accept. batchSize is soft-corrected
// to a positive default here so a direct caller (or a misconfigured
// provider) can never make totalBatches divide by zero.
func NewService(
	cache port.Cache,
	primary adminonlinedevicesvc.AdminOnlineDeviceService,
	idgen SessionIDGenerator,
	batchSize ChatsBatchSize,
) *Service {
	size := int(batchSize)
	if size < 1 {
		size = defaultChatsBatchSize
	}
	return &Service{cache: cache, primary: primary, idgen: idgen, batchSize: size}
}

// StartBootstrap implements BootstrapService.StartBootstrap.
//
// Phase 1 resolves (creates or reuses) the per-device session; Phase 2
// then records the requesting device in the user's requesting-devices
// SET. The SET write runs only AFTER the session is resolved, and is
// best-effort: the session is already committed, so a tracking failure
// must not fail the bootstrap.
func (s *Service) StartBootstrap(ctx context.Context, userID, deviceID string) (Session, error) {
	session, err := s.resolveSession(ctx, userID, deviceID)
	if err != nil {
		return Session{}, err
	}
	// Phase 2 — track this device in the user's requesting-devices SET.
	s.trackRequestingDevice(ctx, userID, deviceID)
	return session, nil
}

// resolveSession is the Phase 1 session lifecycle: create the per-device
// bootstrap session if absent, or return the existing one (idempotent),
// race-safe via SET NX EX.
func (s *Service) resolveSession(ctx context.Context, userID, deviceID string) (Session, error) {
	key := keys.BootstrapSession(deviceID)

	// Case 2 (fast path) — a session already exists: reuse it verbatim
	// so reconnects/retries are idempotent.
	if existing, found, err := s.readSession(ctx, key); err != nil {
		return Session{}, err
	} else if found {
		return existing, nil
	}

	// Case 1 — first bootstrap. Resolve the user's primary (mobile)
	// device. A missing primary device is NOT an error: the session is
	// created with an empty primaryDeviceId and primaryStatus=offline.
	primaryDeviceID, primaryOnline, err := s.primary.GetPrimaryDevice(ctx, userID)
	if err != nil {
		return Session{}, fmt.Errorf("device-bootstrap: resolve primary device: %w", err)
	}
	primaryStatus := PrimaryOffline
	if primaryOnline {
		primaryStatus = PrimaryOnline
	}

	now := time.Now().UnixMilli()
	session := Session{
		SessionID:           s.idgen.NewBootstrapSessionID(), // server-owned; client never supplies it
		DeviceID:            deviceID,
		UserID:              userID,
		PrimaryDeviceID:     primaryDeviceID,
		Status:              StatusPending,
		PrimaryStatus:       primaryStatus,
		NextBatchIndex:      0,
		ChatsCount:          0, // unknown until the accept event supplies it
		TotalBatches:        0, // derived from ChatsCount on accept
		ChatsBatchSize:      0, // snapshotted from config on accept
		LastDeliveredBatch:  0, // batch-transfer progress; advanced in Phase 2
		LastAckedByWebBatch: 0, // batch-transfer progress; advanced in Phase 2
		CreatedAt:           now,
		UpdatedAt:           now,
	}
	blob, err := json.Marshal(session)
	if err != nil {
		return Session{}, fmt.Errorf("device-bootstrap: marshal session: %w", err)
	}

	// Atomic create-if-absent — SET key value NX EX 7200. NX guarantees
	// only the first concurrent request creates the session; EX bounds
	// its lifetime. created==false means another request won the race.
	created, err := s.cache.SetNX(ctx, key, blob, bootstrapSessionTTL)
	if err != nil {
		return Session{}, fmt.Errorf("device-bootstrap: setnx session: %w", err)
	}
	if created {
		return session, nil
	}

	// Lost the create race: a concurrent request already created the
	// session between our read and our SETNX. Re-read and return the
	// winner's session (degrade to Case 2) rather than creating a
	// duplicate.
	existing, found, err := s.readSession(ctx, key)
	if err != nil {
		return Session{}, err
	}
	if !found {
		// created==false yet the key is now absent — only possible if
		// it expired in the microsecond window. Surface as infra error;
		// the client retries.
		return Session{}, fmt.Errorf("device-bootstrap: session absent after lost SET NX race (device %q)", deviceID)
	}
	return existing, nil
}

// trackRequestingDevice records deviceID in the user's
// requesting-devices SET (Phase 2). SADD + EXPIRE run in a SINGLE
// pipelined round-trip (SAddWithExpireBatch) so the SET is never left
// without a TTL — the atomicity the spec requires. SADD is naturally
// idempotent, so repeated requests from the same device never
// duplicate, and the TTL is refreshed (aligned with the session's
// 2-hour TTL) on every call so the SET stays alive while devices keep
// requesting.
//
// BEST-EFFORT: the session is already committed by the time we get
// here, so a SET-write failure is logged and swallowed rather than
// failing the bootstrap. A missed add self-heals on the device's next
// request_bootstrap.
func (s *Service) trackRequestingDevice(ctx context.Context, userID, deviceID string) {
	item := port.SAddItem{Key: keys.BootstrapRequestedDevices(userID), Members: []string{deviceID}}
	if err := s.cache.SAddWithExpireBatch(ctx, []port.SAddItem{item}, bootstrapSessionTTL); err != nil {
		logger.Warn("device-bootstrap: track requesting device failed (best-effort; session already committed)",
			"user_id", userID, "device_id", deviceID, "err", err)
	}
}

// AcceptBootstrap implements BootstrapService.AcceptBootstrap — the
// Phase 4 primary-device acceptance. Every rejection path is a silent
// logged no-op (the flow emits nothing to any client).
func (s *Service) AcceptBootstrap(ctx context.Context, sessionID, targetDeviceID, callerDeviceID string, chatsCount int) (Session, bool, error) {
	// Required fields are validated at the transport edge; guard again
	// defensively so a direct caller cannot no-op-write on empties or a
	// negative chatsCount.
	if sessionID == "" || targetDeviceID == "" || chatsCount < 0 {
		return Session{}, false, nil
	}

	key := keys.BootstrapSession(targetDeviceID)
	session, found, err := s.readSession(ctx, key)
	if err != nil {
		return Session{}, false, err // infra failure — caller logs; nothing reaches a client
	}
	if !found {
		// No session for this device — nothing to advance.
		logger.Info("device-bootstrap: accept ignored — no session",
			"target_device_id", targetDeviceID)
		return Session{}, false, nil
	}

	// Integrity: the accept must reference the session we resolved.
	if sessionID != session.SessionID {
		logger.Warn("device-bootstrap: accept ignored — sessionId mismatch",
			"target_device_id", targetDeviceID, "session_id", sessionID)
		return Session{}, false, nil
	}

	// Caller authorization: ONLY the session's primary (mobile) device
	// may advance it. Any other caller is silently ignored — this is
	// what stops a non-primary device from progressing the session.
	if callerDeviceID == "" || callerDeviceID != session.PrimaryDeviceID {
		logger.Warn("device-bootstrap: accept ignored — caller is not the primary device",
			"target_device_id", targetDeviceID, "caller_device_id", callerDeviceID)
		return Session{}, false, nil
	}

	// Authorized from here on. A non-pending session is an IDEMPOTENT
	// no-op: a re-accept after the first transition changes nothing, so
	// skip the write but still return the session (authorized=true) so
	// the caller re-emits start_transfer reflecting current state.
	if session.Status != StatusPending {
		logger.Debug("device-bootstrap: accept is a no-op — session not pending",
			"target_device_id", targetDeviceID, "status", session.Status)
		return session, true, nil
	}

	// Transition pending → in_progress, record the mobile client's chat
	// total + the derived batch count + the batch size used, and refresh
	// updatedAt. All three batch fields are written together so a reader
	// (and the start_transfer frame) sees a consistent snapshot.
	session.Status = StatusInProgress
	session.ChatsCount = chatsCount
	session.ChatsBatchSize = s.batchSize
	session.TotalBatches = totalBatches(chatsCount, s.batchSize)
	session.UpdatedAt = time.Now().UnixMilli()
	blob, err := json.Marshal(session)
	if err != nil {
		return Session{}, false, fmt.Errorf("device-bootstrap: marshal accepted session: %w", err)
	}

	// Persist preserving the existing TTL (see keepTTLSetScript) so the
	// session still expires on its original schedule.
	if _, err := s.cache.Eval(ctx, keepTTLSetScript, []string{key}, []any{string(blob)}); err != nil {
		return Session{}, false, fmt.Errorf("device-bootstrap: persist accepted session: %w", err)
	}
	logger.Info("device-bootstrap: session accepted (pending → in_progress)",
		"target_device_id", targetDeviceID, "session_id", session.SessionID)
	return session, true, nil
}

// totalBatches returns the number of transfer batches needed for
// chatsCount chats at batchSize chats per batch: ceil(chatsCount /
// batchSize). chatsCount is validated non-negative upstream and
// batchSize is guaranteed >= 1 by NewService, so the integer
// ceiling-division (chatsCount + batchSize - 1) / batchSize is exact and
// panic-free. chatsCount == 0 yields 0 (no empty batch); an exact
// multiple yields no trailing partial batch.
func totalBatches(chatsCount, batchSize int) int {
	return (chatsCount + batchSize - 1) / batchSize
}

// readSession GETs the session blob and unmarshals it. found=false on
// a clean miss (err==nil). A JSON-unmarshal failure is surfaced as an
// error (corrupt session state is an infra/contract problem, not a
// miss).
func (s *Service) readSession(ctx context.Context, key string) (Session, bool, error) {
	raw, found, err := s.cache.Get(ctx, key)
	if err != nil {
		return Session{}, false, fmt.Errorf("device-bootstrap: get session: %w", err)
	}
	if !found {
		return Session{}, false, nil
	}
	var session Session
	if err := json.Unmarshal(raw, &session); err != nil {
		return Session{}, false, fmt.Errorf("device-bootstrap: unmarshal session: %w", err)
	}
	return session, true, nil
}

// Compile-time assertion that Service satisfies the interface.
var _ BootstrapService = (*Service)(nil)
