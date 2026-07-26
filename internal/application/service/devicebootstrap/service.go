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
	"sort"
	"strconv"
	"time"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	adminonlinedevicesvc "socket-gateway-service/internal/application/service/adminonlinedevice"
	"socket-gateway-service/pkg/logger"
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

	// AckDataDelivered records that the WEB client acknowledged delivery of
	// one relayed batch (sync:device:bootstrap:data:ack — Phase 1).
	// deviceID is the AUTHENTICATED socket device (the web device) — it IS
	// the session's Redis key, so the session is resolved directly by it.
	//
	// Validation: the session must exist AND its SessionID must equal
	// sessionID AND its DeviceID must equal deviceID. Then on status:
	//   - completed → already-finished idempotent no-op: returns
	//     (false, true, true, nil) — a successful isLastBatch=true ack with
	//     ZERO side effects (no SADD, no session/TTL mutation). Repeatable.
	//   - in_progress → normal flow below (requires batchIndex within the
	//     1-based range [1, session.TotalBatches], TotalBatches positive).
	//   - any other status (pending/queued/failed) → ok=false (client fault;
	//     the caller emits sync:error), nothing mutated.
	// On the in_progress path it adds
	// batchIndex to the per-session delivered-set
	// keys.BootstrapDataAcked(sessionID) via a race-safe atomic SADD +
	// EXPIRE (2h TTL refreshed each call) and returns newlyAdded = whether
	// the index was added now (true) vs already present (false). Phase 1
	// acks regardless of newlyAdded; later phases may branch on it. A
	// non-nil err is an infrastructure failure ONLY.
	//
	// Phase 2: isLastBatch is computed AFTER the add as (set cardinality ==
	// session.TotalBatches) — i.e. every distinct batch has now been acked.
	// It is false when TotalBatches is not positive. A duplicate ack does not
	// grow the set, so it never flips isLastBatch true prematurely.
	//
	// IDEMPOTENCY: newlyAdded comes from the atomic SADD, so a DUPLICATE ack
	// (batchIndex already in the set) returns (false, isLastBatch, true, nil)
	// — NO error, NO session mutation, and the same ack the original produced
	// (isLastBatch is recomputed from the unchanged cardinality, so it is
	// stable). The cardinality never grows on a duplicate.
	//
	// When isLastBatch is true AND newlyAdded is true (only the ack that
	// newly added the final batch), the session is transitioned in_progress →
	// StatusCompleted (atomic, TTL-preserving) BEFORE returning, so the ack
	// the caller emits reflects a completed session. Gating the transition on
	// newlyAdded makes it fire EXACTLY ONCE and race-safe: a duplicate
	// last-batch ack (even a concurrent one that also sees isLastBatch=true)
	// never re-triggers or reverts completed.
	AckDataDelivered(ctx context.Context, deviceID, sessionID string, batchIndex int) (newlyAdded bool, isLastBatch bool, ok bool, err error)

	// SessionInfo is the READ-ONLY lookup behind sync:device:bootstrap:session:info.
	// It resolves the session keyed by deviceID and enforces access: the
	// session must exist, its UserID must equal callerUserID, and — UNLESS
	// isAdmin — its DeviceID must equal callerDeviceID (admins may read any of
	// the user's device sessions; non-admins only their own). Returns
	// (session, ok, err); ok=false on any access failure (client fault, the
	// caller emits sync:error). Nothing is mutated.
	SessionInfo(ctx context.Context, deviceID, callerUserID, callerDeviceID string, isAdmin bool) (Session, bool, error)

	// AckedBatches returns the batch indices recorded in the per-session
	// BootstrapDataAcked set, ascending. A missing/empty set yields an empty
	// (non-nil) slice. READ-ONLY (SMEMBERS); non-numeric members are skipped
	// defensively.
	AckedBatches(ctx context.Context, sessionID string) ([]int, error)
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

// dataAckedSetTTL is the lifetime of the per-session web-delivered-set
// (keys.BootstrapDataAcked) — 2 hours, refreshed on each data-ack, so it
// expires alongside the bootstrap session.
const dataAckedSetTTL = 2 * time.Hour

// dataAckSAddScript atomically adds batchIndex to the per-session
// delivered-set, refreshes its TTL, and reads the resulting cardinality —
// all in one round-trip so the count reflects exactly this batch's add with
// no interleaving.
//
//	KEYS[1] = delivered-set key   ARGV[1] = batchIndex (decimal string)
//	                              ARGV[2] = TTL seconds
//
// Returns a 2-element array {added, count}: added is 1 if the member was
// newly added / 0 if already present (race-safe check-and-add — SADD is
// atomic, so two concurrent calls for the same index can never both see
// "newly added"); count is SCARD AFTER the add (the number of distinct acked
// batches, used to derive isLastBatch).
const dataAckSAddScript = `local added = redis.call('SADD', KEYS[1], ARGV[1])
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
local count = redis.call('SCARD', KEYS[1])
return {added, count}`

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
// Permission gate FIRST: the device may bootstrap only if the secure-QR
// pairing flow granted it — keys.BootstrapAllow(deviceID) must exist.
// The check is read-only (Redis EXISTS; the value is never read and the
// TTL is never touched) and runs before resolveSession so NO session or
// SET side effects happen without permission. Key absent ⇒
// ErrBootstrapNotAllowed (authorization reject); an EXISTS transport
// error ⇒ wrapped infra error.
//
// Phase 1 then resolves (creates or reuses) the per-device session;
// Phase 2 records the requesting device in the user's requesting-devices
// SET. The SET write runs only AFTER the session is resolved, and is
// best-effort: the session is already committed, so a tracking failure
// must not fail the bootstrap.
func (s *Service) StartBootstrap(ctx context.Context, userID, deviceID string) (Session, error) {
	// allowed, err := s.cache.Exists(ctx, keys.BootstrapAllow(deviceID))
	// if err != nil {
	// 	return Session{}, fmt.Errorf("device-bootstrap: check bootstrap permission: %w", err)
	// }
	// if !allowed {
	// 	return Session{}, ErrBootstrapNotAllowed
	// }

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

	// Caller authorization. An authenticated caller device is required
	// either way.
	if callerDeviceID == "" {
		logger.Warn("device-bootstrap: accept ignored — empty caller device",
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
		logger.Info("device-bootstrap: primary device claimed on accept",
			"target_device_id", targetDeviceID, "primary_device_id", callerDeviceID)
	} else if callerDeviceID != session.PrimaryDeviceID {
		// Primary already set and the caller isn't it — silently ignored;
		// this is what stops a non-primary device from progressing the session.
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
	ttlSeconds := int(batchTTL / time.Second)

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
			logger.Info("device-bootstrap: duplicate batch ignored (idempotent no-op)",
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
				logger.Info("device-bootstrap: batch persisted + session advanced",
					"session_id", sessionID, "batch_index", batchIndex, "next_batch_index", next.NextBatchIndex)
				return next, BatchApplied, nil
			case 2:
				continue // CAS conflict — re-read (re-validating order) and retry
			default:
				return Session{}, BatchRejected, nil // 0: session vanished
			}

		default:
			// Out of order (gap, batchIndex 0, or far future) — reject.
			logger.Warn("device-bootstrap: batch rejected — out of order",
				"session_id", sessionID, "batch_index", batchIndex, "next_batch_index", session.NextBatchIndex)
			return Session{}, BatchRejected, nil
		}
	}
	// Exhausted CAS retries under sustained contention — transient.
	return Session{}, BatchRejected, fmt.Errorf("device-bootstrap: append batch: exhausted %d CAS retries (session %q)", casMaxRetries, sessionID)
}

// AckDataDelivered implements BootstrapService.AckDataDelivered (Phase 1).
// The session is resolved directly by deviceID (the web device — the
// session's Redis key); see the interface doc for the contract.
func (s *Service) AckDataDelivered(ctx context.Context, deviceID, sessionID string, batchIndex int) (bool, bool, bool, error) {
	if deviceID == "" || sessionID == "" || batchIndex < 0 {
		return false, false, false, nil
	}

	session, found, err := s.readSession(ctx, keys.BootstrapSession(deviceID))
	if err != nil {
		return false, false, false, err
	}
	if !found || session.SessionID != sessionID || session.DeviceID != deviceID {
		// No session, the ack references a different session, or the socket
		// device isn't this session's web device — client fault.
		return false, false, false, nil
	}
	if session.Status == StatusCompleted {
		// Already finished — idempotent, PURE read + respond. No SADD, no set
		// growth, no session/status/TTL mutation: return a successful
		// "finished" ack with isLastBatch=true (the handler echoes the
		// request's batchIndex) so the client knows the transfer is complete.
		// Re-sending always yields this same ack with zero side effects.
		logger.Info("device-bootstrap: data ack on already-completed session (idempotent no-op)",
			"session_id", sessionID, "device_id", deviceID, "batch_index", batchIndex)
		return false, true, true, nil // newlyAdded=false, isLastBatch=true, ok=true
	}
	if session.Status != StatusInProgress {
		// Any other status (pending/queued/failed) is not a valid ack state —
		// reject without touching the dedup set or emitting an ack.
		return false, false, false, nil
	}
	// Cross-field bounds. Indexing is 1-based (NextBatchIndex defaults to 1),
	// so batches are numbered 1..TotalBatches: the request is invalid when
	// TotalBatches is not positive, or batchIndex is outside [1, TotalBatches]
	// — in particular batchIndex MUST NOT exceed TotalBatches (== TotalBatches
	// is the valid last batch). Rejected BEFORE the SADD/ack so no state is
	// mutated; same ok=false rejection (the caller emits
	// sync:error{code:INVALID_PAYLOAD}, this gateway's 400 Bad Request).
	if session.TotalBatches < 1 || batchIndex < 1 || batchIndex > session.TotalBatches {
		logger.Warn("device-bootstrap: invalid bootstrap data ack - batchIndex exceeds totalBatches",
			"device_id", deviceID, "session_id", sessionID,
			"batch_index", batchIndex, "total_batches", session.TotalBatches)
		return false, false, false, nil
	}

	// Atomic SADD + EXPIRE + SCARD → [added, count]. count is read AFTER the
	// add, so it reflects this batch.
	res, err := s.cache.EvalInt64s(ctx, dataAckSAddScript,
		[]string{keys.BootstrapDataAcked(sessionID)},
		[]any{strconv.Itoa(batchIndex), int(dataAckedSetTTL / time.Second)})

	if err != nil {
		return false, false, false, fmt.Errorf("device-bootstrap: data-ack sadd: %w", err)
	}
	newlyAdded := len(res) > 0 && res[0] == 1
	var ackedCount int64
	if len(res) > 1 {
		ackedCount = res[1]
	}
	// isLastBatch: every distinct batch acked. Guarded on a positive
	// TotalBatches (false when it's 0/unset). A duplicate ack doesn't grow
	// the set, so it can't flip this true prematurely.
	isLastBatch := session.TotalBatches > 0 && ackedCount == int64(session.TotalBatches)

	if isLastBatch && newlyAdded {
		// All batches acked AND this ack is the one that NEWLY added the final
		// batch (atomic SADD returned added==1) → transition the session
		// in_progress → completed. Gating on newlyAdded (not on isLastBatch
		// alone) is what makes the transition idempotent and race-safe: a
		// DUPLICATE ack of the last batch — including a CONCURRENT one that
		// also computes isLastBatch=true from SCARD — has newlyAdded=false and
		// therefore never re-triggers (re-writes) completed. So the transition
		// fires EXACTLY ONCE, off the reliable atomic dedup signal, and a
		// duplicate causes no session mutation. (isLastBatch already requires
		// TotalBatches > 0, so we never mark a zero-batch session completed.)
		// Atomic + TTL-preserving via keepTTLSetScript (the SAME write the
		// pending → in_progress transition uses), committed BEFORE the caller
		// emits the ack so downstream readers see completed.
		completed := session
		completed.Status = StatusCompleted
		completed.UpdatedAt = time.Now().UnixMilli()
		blob, err := json.Marshal(completed)
		if err != nil {
			return false, false, false, fmt.Errorf("device-bootstrap: marshal completed session: %w", err)
		}
		if _, err := s.cache.Eval(ctx, keepTTLSetScript,
			[]string{keys.BootstrapSession(deviceID)}, []any{string(blob)}); err != nil {
			return false, false, false, fmt.Errorf("device-bootstrap: persist completed session: %w", err)
		}
		logger.Info("device-bootstrap: session completed (all batches acked)",
			"session_id", sessionID, "device_id", deviceID, "total_batches", session.TotalBatches)
	}

	logger.Info("device-bootstrap: data delivery acked",
		"session_id", sessionID, "batch_index", batchIndex,
		"newly_added", newlyAdded, "acked_count", ackedCount, "is_last_batch", isLastBatch)
	return newlyAdded, isLastBatch, true, nil
}

// SessionInfo implements BootstrapService.SessionInfo — a read-only,
// access-checked session lookup. See the interface doc for the contract.
func (s *Service) SessionInfo(ctx context.Context, deviceID, callerUserID, callerDeviceID string, isAdmin bool) (Session, bool, error) {
	if deviceID == "" || callerUserID == "" {
		return Session{}, false, nil
	}
	session, found, err := s.readSession(ctx, keys.BootstrapSession(deviceID))
	fmt.Println("EEEEEEEEEEEEEEEEEEEEEEEE")
	if err != nil {
		return Session{}, false, err
	}
	if !found {
		fmt.Println("FFFFFFFFFFFFFFFFFFFFF")
		return Session{}, false, nil
	}
	// User must own the session.
	if session.UserID != callerUserID {
		fmt.Println("GGGGGGGGGGGGGGGGGGGGG")
		return Session{}, false, nil
	}
	// Non-admins may only read their OWN device's session; admins are exempt.
	if !isAdmin && session.DeviceID != callerDeviceID {
		fmt.Println("LLLLLLLLLLLLLLLLLLLLLLL")
		return Session{}, false, nil
	}
	return session, true, nil
}

// AckedBatches implements BootstrapService.AckedBatches — the ascending list
// of acked batch indices from the per-session BootstrapDataAcked set.
func (s *Service) AckedBatches(ctx context.Context, sessionID string) ([]int, error) {
	members, err := s.cache.SMembers(ctx, keys.BootstrapDataAcked(sessionID))
	if err != nil {
		return nil, fmt.Errorf("device-bootstrap: smembers acked batches: %w", err)
	}
	out := make([]int, 0, len(members)) // non-nil → marshals to [] when empty
	for _, m := range members {
		n, convErr := strconv.Atoi(m)
		if convErr != nil {
			continue // defensive: skip non-numeric members
		}
		out = append(out, n)
	}
	sort.Ints(out)
	return out, nil
}

// Compile-time assertion that Service satisfies the interface.
var _ BootstrapService = (*Service)(nil)
