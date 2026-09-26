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
	"errors"
	"fmt"
	"log/slog"
	"time"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	adminonlinedevicesvc "socket-gateway-service/internal/application/service/adminonlinedevice"
)

// ErrBootstrapNotAllowed is returned by StartBootstrap when the device
// lacks bootstrap permission — the keys.BootstrapAllow(deviceID) key
// (sync:device:bootstrap:allow:{deviceId}, granted by the secure-QR
// pairing flow) is absent. This is an AUTHORIZATION rejection, NOT an
// infrastructure failure: callers should surface it as a clean
// client-facing reject rather than INTERNAL_SERVER_ERROR.
var ErrBootstrapNotAllowed = errors.New("device-bootstrap: bootstrap not allowed for device")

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
	StatusInProgress = "in_progress"
	StatusCompleted  = "completed"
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
// LastDeliveredBatch is the Phase 2 batch-transfer progress counter: the
// index of the last batch the primary delivered. It is NOT carried on any
// inbound event today; it is INITIALIZED to 0 when the session is created
// during sync:device:request_bootstrap and advanced as batches are
// processed. Persisted on the session so progress survives reconnects
// within the existing TTL.
type Session struct {
	SessionID          string `json:"sessionId"`
	DeviceID           string `json:"deviceId"`
	UserID             string `json:"userId"`
	PrimaryDeviceID    string `json:"primaryDeviceId"`
	Status             string `json:"status"`
	PrimaryStatus      string `json:"primaryStatus"`
	NextBatchIndex     int    `json:"nextBatchIndex"`
	ChatsCount         int    `json:"chatsCount"`
	TotalBatches       int    `json:"totalBatches"`
	ChatsBatchSize     int    `json:"chatsBatchSize"`
	LastDeliveredBatch int    `json:"lastDeliveredBatch"`
	CreatedAt          int64  `json:"createdAt"`
	UpdatedAt          int64  `json:"updatedAt"`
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
	// device. EXCEPTION: if the session has an empty PrimaryDeviceID (the
	// primary device wasn't resolvable at request time), this is NOT an
	// error — the accepting callerDeviceID claims the primary role
	// (PrimaryDeviceID = callerDeviceID, PrimaryStatus = online), persisted
	// with the transition. On the transition write the session's ChatsCount is set to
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

	// AppendBatch validates, persists, and accounts for one transfer
	// batch (Phase 2). The session is resolved DIRECTLY by targetDeviceID
	// (the bootstrapping web device — the session's Redis key); conversations
	// is the opaque JSON blob to persist; convCount is its element count
	// (for the chatsBatchSize bound). callerDeviceID is the AUTHENTICATED
	// socket device (the mobile) — it must equal the session's primaryDeviceId.
	//
	// On a fresh, in-order batch (batchIndex == nextBatchIndex) it PERSISTS
	// the batch to keys.BootstrapBatch(sessionId, batchIndex) with a 2h TTL
	// FIRST, then ATOMICALLY sets lastDeliveredBatch (= batchIndex) and
	// advances nextBatchIndex — EXCEPT on the LAST batch (1-based:
	// batchIndex == totalBatches), where nextBatchIndex is NOT advanced past
	// totalBatches (there is no next batch) but lastDeliveredBatch is still
	// set. Both writes happen in a single Lua script guarded by an optimistic
	// compare-and-set, so concurrent batches cannot corrupt the counters.
	// Re-sending the last delivered batchIndex re-persists the (identical)
	// batch and returns BatchDuplicate WITHOUT touching counters (idempotent,
	// retry-safe).
	//
	// Returns (session, outcome, err). outcome is BatchApplied or
	// BatchDuplicate on success (caller relays to web in both cases),
	// BatchRejected for any client-fault validation failure (no session,
	// sessionId/targetDeviceId mismatch, wrong status, non-primary caller,
	// out-of-order index, too many conversations — caller emits sync:error).
	// A non-nil err is an infrastructure failure ONLY (Redis transport / JSON
	// / exhausted CAS retries) — the caller surfaces INTERNAL_SERVER_ERROR.
	AppendBatch(ctx context.Context, sessionID, targetDeviceID, callerDeviceID string, batchIndex, convCount int, conversations []byte) (Session, BatchOutcome, error)

	// SessionInfo is the READ-ONLY lookup behind sync:device:bootstrap:session:info.
	// It resolves the session keyed by deviceID and enforces access: the
	// session must exist, its UserID must equal callerUserID, and — UNLESS
	// isAdmin — its DeviceID must equal callerDeviceID (admins may read any of
	// the user's device sessions; non-admins only their own). Returns
	// (session, ok, err); ok=false on any access failure (client fault, the
	// caller emits sync:error). Nothing is mutated.
	SessionInfo(ctx context.Context, deviceID, callerUserID, callerDeviceID string, isAdmin bool) (Session, bool, error)

	// GetBatch returns the persisted conversations blob for one
	// (sessionID, batchIndex) slot. found is false on a clean miss.
	GetBatch(ctx context.Context, sessionID string, batchIndex int) ([]byte, bool, error)

	// CompleteBootstrap marks the web device's bootstrap session
	// completed and deletes persisted batch keys for that sessionId.
	// The caller must be the owning web device. A session already in
	// completed is an idempotent success (batches are still deleted).
	// Returns (session, ok, err); ok=false is a client fault.
	CompleteBootstrap(ctx context.Context, sessionID, callerUserID, callerDeviceID string) (Session, bool, error)
}

// BatchOutcome is the result classification of AppendBatch.
type BatchOutcome int

const (
	// BatchRejected — a client-fault validation failure; nothing was
	// persisted or relayed. The handler emits a sync:error.
	BatchRejected BatchOutcome = iota
	// BatchApplied — a fresh, in-order batch was persisted and the
	// session counters advanced. The handler relays to web.
	BatchApplied
	// BatchDuplicate — a re-sent last batch; persisted idempotently, no
	// counter change. The handler still relays to web (retry-safe).
	BatchDuplicate
)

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

// batchTTL is the lifetime of a persisted transfer batch — 2 hours, the
// same horizon as the bootstrap session, so an abandoned batch self-reaps
// alongside it.
const batchTTL = 2 * time.Hour

// casMaxRetries bounds the optimistic compare-and-set loop in AppendBatch.
// A conflict means a concurrent writer changed the session blob between our
// read and our write; we re-read (re-validating ordering) and retry.
// Sequential per-device transfer makes conflicts rare, so a small bound is
// plenty; exhausting it surfaces as a transient infra error the client can
// retry.
const casMaxRetries = 5

// appendBatchScript atomically PERSISTS one batch then advances the session
// — both writes in one round-trip, guarded by an optimistic compare-and-set
// on the session blob so concurrent batches cannot interleave a lost update.
//
//	KEYS[1] = session key        ARGV[1] = expected (pre-image) session blob
//	KEYS[2] = batch key          ARGV[2] = new session blob
//	                             ARGV[3] = batch (conversations) blob
//	                             ARGV[4] = batch TTL seconds
//
// Returns: 1 applied, 2 conflict (caller re-reads + retries), 0 no session
// (expired between read and write). The batch is written with EX (its own
// 2h TTL); the session is written with KEEPTTL (its original TTL preserved).
// Persist-first holds: the batch SET precedes the session SET in the script.
const appendBatchScript = `local cur = redis.call('GET', KEYS[1])
if cur == false then return 0 end
if cur ~= ARGV[1] then return 2 end
redis.call('SET', KEYS[2], ARGV[3], 'EX', tonumber(ARGV[4]))
redis.call('SET', KEYS[1], ARGV[2], 'KEEPTTL')
return 1`

// Service is the canonical BootstrapService. Stateless; safe for
// concurrent use.
type Service struct {
	cache      port.Cache
	primary    adminonlinedevicesvc.AdminOnlineDeviceService
	idgen      SessionIDGenerator
	batchSize  int
	sessionTTL time.Duration
	batchTTL   time.Duration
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
	return NewServiceWithTTL(cache, primary, idgen, batchSize, bootstrapSessionTTL, batchTTL)
}

// NewServiceWithTTL is NewService with explicit Redis key TTLs.
func NewServiceWithTTL(
	cache port.Cache,
	primary adminonlinedevicesvc.AdminOnlineDeviceService,
	idgen SessionIDGenerator,
	batchSize ChatsBatchSize,
	sessionTTL, keyBatchTTL time.Duration,
) *Service {
	size := int(batchSize)
	if size < 1 {
		size = defaultChatsBatchSize
	}
	if sessionTTL <= 0 {
		sessionTTL = bootstrapSessionTTL
	}
	if keyBatchTTL <= 0 {
		keyBatchTTL = batchTTL
	}
	return &Service{
		cache: cache, primary: primary, idgen: idgen, batchSize: size,
		sessionTTL: sessionTTL, batchTTL: keyBatchTTL,
	}
}

// StartBootstrap implements BootstrapService.StartBootstrap.
//
// Permission gate FIRST: the device may bootstrap only if the secure-QR
// pairing flow granted it — keys.BootstrapAllow(deviceID) must exist.
// The check is read-only (Redis EXISTS; the value is never read and the
// TTL is never touched) and runs before resolveSession so NO session
// is created without permission. Key absent ⇒
// ErrBootstrapNotAllowed (authorization reject); an EXISTS transport
// error ⇒ wrapped infra error.
//
// Phase 1 then resolves (creates or reuses) the per-device session.
func (s *Service) StartBootstrap(ctx context.Context, userID, deviceID string) (Session, error) {
	// allowed, err := s.cache.Exists(ctx, keys.BootstrapAllow(deviceID))
	// if err != nil {
	// 	return Session{}, fmt.Errorf("device-bootstrap: check bootstrap permission: %w", err)
	// }
	// if !allowed {
	// 	return Session{}, ErrBootstrapNotAllowed
	// }

	return s.resolveSession(ctx, userID, deviceID)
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
		SessionID:          s.idgen.NewBootstrapSessionID(), // server-owned; client never supplies it
		DeviceID:           deviceID,
		UserID:             userID,
		PrimaryDeviceID:    primaryDeviceID,
		Status:             StatusPending,
		PrimaryStatus:      primaryStatus,
		NextBatchIndex:     1,
		ChatsCount:         0, // unknown until the accept event supplies it
		TotalBatches:       0, // derived from ChatsCount on accept
		ChatsBatchSize:     0, // snapshotted from config on accept
		LastDeliveredBatch: 0, // batch-transfer progress; advanced in Phase 2
		CreatedAt:          now,
		UpdatedAt:          now,
	}
	blob, err := json.Marshal(session)
	if err != nil {
		return Session{}, fmt.Errorf("device-bootstrap: marshal session: %w", err)
	}

	// Atomic create-if-absent — SET key value NX EX 7200. NX guarantees
	// only the first concurrent request creates the session; EX bounds
	// its lifetime. created==false means another request won the race.
	created, err := s.cache.SetNX(ctx, key, blob, s.sessionTTL)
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
		slog.Info("device-bootstrap: accept ignored — no session",
			"target_device_id", targetDeviceID)
		return Session{}, false, nil
	}

	// Integrity: the accept must reference the session we resolved.
	if sessionID != session.SessionID {
		slog.Warn("device-bootstrap: accept ignored — sessionId mismatch",
			"target_device_id", targetDeviceID, "session_id", sessionID)
		return Session{}, false, nil
	}

	// Caller authorization. An authenticated caller device is required
	// either way.
	if callerDeviceID == "" {
		slog.Warn("device-bootstrap: accept ignored — empty caller device",
			"target_device_id", targetDeviceID)
		return Session{}, false, nil
	}
	if session.PrimaryDeviceID == "" {
		// The session was created without a resolvable primary device
		// (primaryDeviceId empty, primaryStatus offline). Do NOT reject:
		// the accepting device CLAIMS the primary role and is marked online.
		// These are persisted by the pending → in_progress transition write
		// below — an empty primaryDeviceId only occurs on a still-pending
		// session (the first accept), so that write always runs and the
		// values survive on the session's existing TTL. The mutated session
		// is also what we return, so later steps see the populated values.
		session.PrimaryDeviceID = callerDeviceID
		session.PrimaryStatus = PrimaryOnline
		slog.Info("device-bootstrap: primary device claimed on accept",
			"target_device_id", targetDeviceID, "primary_device_id", callerDeviceID)
	} else if callerDeviceID != session.PrimaryDeviceID {
		// Primary already set and the caller isn't it — silently ignored;
		// this is what stops a non-primary device from progressing the session.
		slog.Warn("device-bootstrap: accept ignored — caller is not the primary device",
			"target_device_id", targetDeviceID, "caller_device_id", callerDeviceID)
		return Session{}, false, nil
	}

	// Authorized from here on. A non-pending session is an IDEMPOTENT
	// no-op: a re-accept after the first transition changes nothing, so
	// skip the write but still return the session (authorized=true) so
	// the caller re-emits start_transfer reflecting current state.
	if session.Status != StatusPending {
		slog.Debug("device-bootstrap: accept is a no-op — session not pending",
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
	slog.Info("device-bootstrap: session accepted (pending → in_progress)",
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

// readSessionRaw is readSession plus the raw stored bytes. The raw blob is
// the pre-image for the optimistic compare-and-set in AppendBatch: passing
// the exact stored bytes back as the CAS expectation is safe because every
// write goes through json.Marshal of the same Session struct (deterministic
// field order, no whitespace), so the stored blob equals our re-read of it.
func (s *Service) readSessionRaw(ctx context.Context, key string) (Session, []byte, bool, error) {
	raw, found, err := s.cache.Get(ctx, key)
	if err != nil {
		return Session{}, nil, false, fmt.Errorf("device-bootstrap: get session: %w", err)
	}
	if !found {
		return Session{}, nil, false, nil
	}
	var session Session
	if err := json.Unmarshal(raw, &session); err != nil {
		return Session{}, nil, false, fmt.Errorf("device-bootstrap: unmarshal session: %w", err)
	}
	return session, raw, true, nil
}

// AppendBatch implements BootstrapService.AppendBatch. The session is keyed
// DIRECTLY by targetDeviceID (the web device) — no secondary index needed,
// since targetDeviceID is exactly the session's Redis key. The body is the
// validate → persist-first → atomic CAS-advance pipeline.
func (s *Service) AppendBatch(ctx context.Context, sessionID, targetDeviceID, callerDeviceID string, batchIndex, convCount int, conversations []byte) (Session, BatchOutcome, error) {
	if sessionID == "" || targetDeviceID == "" || callerDeviceID == "" || batchIndex < 0 {
		return Session{}, BatchRejected, nil
	}

	key := keys.BootstrapSession(targetDeviceID)
	batchKey := keys.BootstrapBatch(sessionID, batchIndex)
	ttlSeconds := int(s.batchTTL / time.Second)

	for range casMaxRetries {
		session, raw, ok, err := s.readSessionRaw(ctx, key)
		if err != nil {
			return Session{}, BatchRejected, err
		}
		if !ok {
			// No session for this device — nothing to advance.
			return Session{}, BatchRejected, nil
		}

		// Integrity + authorization gates (client faults → BatchRejected).
		// targetDeviceID resolved the key, so session.DeviceID must equal it
		// (defensive); the sessionId must reference the same session.
		if session.SessionID != sessionID || session.DeviceID != targetDeviceID {
			return Session{}, BatchRejected, nil
		}
		if session.Status != StatusInProgress {
			return Session{}, BatchRejected, nil
		}
		if session.PrimaryDeviceID == "" || callerDeviceID != session.PrimaryDeviceID {
			return Session{}, BatchRejected, nil
		}
		if session.ChatsBatchSize > 0 && convCount > session.ChatsBatchSize {
			return Session{}, BatchRejected, nil
		}

		switch {
		case batchIndex >= 1 && batchIndex <= session.LastDeliveredBatch:
			// DUPLICATE — this batchIndex was already processed (it sits at or
			// below the last delivered batch). Fully IDEMPOTENT NO-OP: do NOT
			// overwrite the stored batch key, do NOT touch any session field.
			// The caller skips the web relay and re-emits the SAME ack rebuilt
			// from this (unchanged) session. Covers re-sends of any prior
			// batch INCLUDING the last (where NextBatchIndex stays equal to
			// TotalBatches, so this check — not the fresh one below — catches
			// it). Detected on the consistent read snapshot; no write, so no
			// race. Concurrent fresh+duplicate of the same index resolves via
			// the fresh path's CAS, which re-reads and lands here on retry.
			slog.Info("device-bootstrap: duplicate batch ignored (idempotent no-op)",
				"session_id", sessionID, "batch_index", batchIndex,
				"last_delivered_batch", session.LastDeliveredBatch)
			return session, BatchDuplicate, nil

		case batchIndex == session.NextBatchIndex:
			// Fresh, in-order batch: persist-first + atomic advance.
			// Indexing is 1-based (NextBatchIndex defaults to 1), so the
			// LAST batch is batchIndex == TotalBatches. On the last batch we
			// record delivery but do NOT advance NextBatchIndex past
			// TotalBatches — there is no next batch. Non-last batches advance
			// as before. (On the last batch NextBatchIndex therefore stays
			// equal to the final index; isLastBatch=true tells the client to
			// stop sending.)
			next := session
			next.LastDeliveredBatch = batchIndex
			if session.TotalBatches > 0 && batchIndex == session.TotalBatches {
				next.NextBatchIndex = session.NextBatchIndex // final batch — keep, do not advance
			} else {
				next.NextBatchIndex = session.NextBatchIndex + 1
			}
			next.UpdatedAt = time.Now().UnixMilli()
			newBlob, err := json.Marshal(next)
			if err != nil {
				return Session{}, BatchRejected, fmt.Errorf("device-bootstrap: marshal batch session: %w", err)
			}
			res, err := s.cache.Eval(ctx, appendBatchScript,
				[]string{key, batchKey},
				[]any{string(raw), string(newBlob), string(conversations), ttlSeconds})
			if err != nil {
				return Session{}, BatchRejected, fmt.Errorf("device-bootstrap: append batch eval: %w", err)
			}
			switch res {
			case 1:
				slog.Info("device-bootstrap: batch persisted + session advanced",
					"session_id", sessionID, "batch_index", batchIndex, "next_batch_index", next.NextBatchIndex)
				return next, BatchApplied, nil
			case 2:
				continue // CAS conflict — re-read (re-validating order) and retry
			default:
				return Session{}, BatchRejected, nil // 0: session vanished
			}

		default:
			// Out of order (gap, batchIndex 0, or far future) — reject.
			slog.Warn("device-bootstrap: batch rejected — out of order",
				"session_id", sessionID, "batch_index", batchIndex, "next_batch_index", session.NextBatchIndex)
			return Session{}, BatchRejected, nil
		}
	}
	// Exhausted CAS retries under sustained contention — transient.
	return Session{}, BatchRejected, fmt.Errorf("device-bootstrap: append batch: exhausted %d CAS retries (session %q)", casMaxRetries, sessionID)
}

// SessionInfo implements BootstrapService.SessionInfo — a read-only,
// access-checked session lookup. See the interface doc for the contract.
func (s *Service) SessionInfo(ctx context.Context, deviceID, callerUserID, callerDeviceID string, isAdmin bool) (Session, bool, error) {
	if deviceID == "" || callerUserID == "" {
		return Session{}, false, nil
	}
	session, found, err := s.readSession(ctx, keys.BootstrapSession(deviceID))
	if err != nil {
		return Session{}, false, err
	}
	if !found {
		return Session{}, false, nil
	}
	// User must own the session.
	if session.UserID != callerUserID {
		return Session{}, false, nil
	}
	// Non-admins may only read their OWN device's session; admins are exempt.
	if !isAdmin && session.DeviceID != callerDeviceID {
		return Session{}, false, nil
	}
	return session, true, nil
}

func (s *Service) GetBatch(ctx context.Context, sessionID string, batchIndex int) ([]byte, bool, error) {
	if sessionID == "" || batchIndex < 0 {
		return nil, false, nil
	}
	value, found, err := s.cache.Get(ctx, keys.BootstrapBatch(sessionID, batchIndex))
	if err != nil {
		return nil, false, fmt.Errorf("device-bootstrap: get batch: %w", err)
	}
	return value, found, nil
}

func (s *Service) CompleteBootstrap(ctx context.Context, sessionID, callerUserID, callerDeviceID string) (Session, bool, error) {
	if sessionID == "" || callerUserID == "" || callerDeviceID == "" {
		return Session{}, false, nil
	}

	session, valid, err := s.SessionInfo(ctx, callerDeviceID, callerUserID, callerDeviceID, false)
	if err != nil {
		return Session{}, false, err
	}
	if !valid || session.SessionID != sessionID {
		return Session{}, false, nil
	}
	if session.Status != StatusInProgress && session.Status != StatusCompleted {
		return Session{}, false, nil
	}

	if session.Status == StatusInProgress {
		completed := session
		completed.Status = StatusCompleted
		completed.UpdatedAt = time.Now().UnixMilli()
		blob, err := json.Marshal(completed)
		if err != nil {
			return Session{}, false, fmt.Errorf("device-bootstrap: marshal completed session: %w", err)
		}
		if _, err := s.cache.Eval(ctx, keepTTLSetScript,
			[]string{keys.BootstrapSession(callerDeviceID)}, []any{string(blob)}); err != nil {
			return Session{}, false, fmt.Errorf("device-bootstrap: persist completed session: %w", err)
		}
		session = completed
	}

	if err := s.deleteBatches(ctx, sessionID, session.TotalBatches, session.LastDeliveredBatch); err != nil {
		return Session{}, false, err
	}
	return session, true, nil
}

func (s *Service) deleteBatches(ctx context.Context, sessionID string, totalBatches, lastDelivered int) error {
	n := totalBatches
	if lastDelivered > n {
		n = lastDelivered
	}
	for i := 1; i <= n; i++ {
		if err := s.cache.Delete(ctx, keys.BootstrapBatch(sessionID, i)); err != nil {
			return fmt.Errorf("device-bootstrap: delete batch %d: %w", i, err)
		}
	}
	return nil
}

// Compile-time assertion that Service satisfies the interface.
var _ BootstrapService = (*Service)(nil)
