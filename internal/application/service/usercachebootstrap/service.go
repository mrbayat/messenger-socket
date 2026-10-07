// Package usercachebootstrap warms up per-user Redis caches at
// IDENTIFY time. On Bootstrap, the service checks each registered
// warmup cache for presence; for any cache that is MISSING, it
// publishes a populate-request message directly to the cache's
// Kafka topic. The downstream Kafka consumer (the cache's owner
// service) rebuilds the cache from its source of truth.
//
// Lifetime + decoupling:
//
//	[WS goroutine]  IDENTIFY_ACK emit → Bootstrap(ctx, userId) → return
//	[pool worker]   per-check EXISTS → kafka publish for misses
//
// Bootstrap is fire-and-forget: it submits one task to the bounded
// AsyncRunner and returns immediately. IDENTIFY_ACK latency is
// unchanged. The closure works on captured locals (userID); the
// cache / publisher / runner are read inside the goroutine using
// taskCtx (background-derived, runner-bounded timeout).
//
// Failure policy: every per-cache error path is log + continue.
// Redis down, Kafka blip, marshal failure — none disconnect the
// socket, none fail IDENTIFY. The next connect retries the bootstrap;
// downstream consumers dedupe (out of scope here — see TODO).
//
// Extensibility: the check list is data-driven. Adding a new warmup
// cache is one new cacheBootstrapCheck entry in checks(); no new
// methods, no new types, no architectural change. The TODO markers
// in checks() are the explicit extension scaffolding.
package usercachebootstrap

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/google/uuid"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/messaging"
)

// UserCacheBootstrapService is the application-side abstraction for
// the IDENTIFY cache-warmup. The IDENTIFY handler depends on this
// interface, not on the concrete struct, so future variations
// (no-op for tests, policy-gated wrapper, etc.) plug in without
// touching the handler.
type UserCacheBootstrapService interface {
	// Bootstrap kicks off async cache warmup for userID. Returns
	// nothing: failure modes are server-internal and recovered by
	// the next IDENTIFY. Non-blocking — the WebSocket goroutine
	// returns before any Redis or Kafka work runs.
	Bootstrap(ctx context.Context, userID string)
}

// Service is the concrete UserCacheBootstrapService backed by the
// existing project primitives (Cache port, KafkaPublisher port,
// AsyncRunner port, key builder). Stateless; safe for concurrent use.
type Service struct {
	cache     port.Cache
	publisher port.KafkaPublisher
	async     port.AsyncRunner
}

// NewService wires the bootstrap from its three ports. No timeout
// parameter: the AsyncRunner injects a fresh background-derived
// taskCtx with the runner's configured per-task budget, which is
// the right place to centralise that policy.
func NewService(
	cache port.Cache,
	publisher port.KafkaPublisher,
	async port.AsyncRunner,
) *Service {
	return &Service{
		cache:     cache,
		publisher: publisher,
		async:     async,
	}
}

// cacheBootstrapCheck describes one warmup cache: how to derive its
// Redis key from the userID, and which Kafka topic + action to use
// when it is missing. The check list (see checks()) is the entire
// extension mechanism — adding a cache = adding an entry here.
type cacheBootstrapCheck struct {
	name   string // operator-facing label for logs / metrics
	keyFor func(userID string) string
	topic  string
	action string
}

// checks returns the warmup-cache registry. Four entries today; two
// TODO markers below stake out the future caches without designing
// anything new. Adding a cache:
//
//  1. Add a key-builder method in internal/application/cache/keys/.
//  2. Add the topic constant in domain/messaging/topics.go.
//  3. Add the action constant alongside it.
//  4. Append one cacheBootstrapCheck entry to this list.
//
// Nothing else changes — the runner loop below is generic over the
// list.
func (s *Service) checks() []cacheBootstrapCheck {
	return []cacheBootstrapCheck{
		{
			name:   "UserBlockList",
			keyFor: keys.UserBlockList,
			topic:  messaging.TopicUserBlockingEvents,
			action: messaging.ActionUserBlockedPopulate,
		},
		{
			name:   "ContactsOutgoing",
			keyFor: keys.ContactsOutgoing,
			topic:  messaging.TopicUserContactsPopulate,
			action: messaging.ActionPopulateContactsCache,
		},
		{
			name:   "AccountPrivacy",
			keyFor: keys.AccountPrivacy,
			topic:  messaging.TopicUserAccountPopulate,
			action: messaging.ActionPopulateAccountPrivacyCache,
		},
		{
			name:   "AccountNotification",
			keyFor: keys.AccountNotification,
			topic:  messaging.TopicUserAccountPopulate,
			action: messaging.ActionPopulateAccountNotificationCache,
		},
		// TODO(profile-cache): warmup for the per-user profile cache.
		//   Needs: keys.UserProfile builder, TopicUserProfilePopulate
		//   constant, ActionPopulateUserProfile constant, and a
		//   downstream consumer in the user-account service.
		// TODO(group-memberships-cache): warmup for the per-user
		//   group-memberships cache. Needs: keys builder, topic
		//   constant, action constant, owner-service consumer.
	}
}

// Bootstrap submits one task to the AsyncRunner that iterates every
// registered check sequentially. Sequential is the right shape for
// four checks: the per-task budget is plenty for 4× EXISTS + 4×
// Kafka publish, and serialising avoids fan-out goroutines that
// would dilute the runner pool's bounded-concurrency guarantee. If
// the check list grows past ~5 the iteration can become per-check
// submissions or an in-task errgroup.
//
// userID is captured by value into the closure; the cache /
// publisher references on s are stable for the process lifetime,
// so closing over the receiver is safe.
//
// Empty userID is a defensive no-op — IDENTIFY guarantees a real
// userID by the time it reaches here, but a future caller that
// skips the guarantee shouldn't be able to inject an empty-key
// EXISTS call into Redis.
func (s *Service) Bootstrap(_ context.Context, userID string) {
	if userID == "" {
		// TODO(observability): increment a
		// "cache_bootstrap_empty_userid" counter. Shouldn't fire.
		return
	}

	s.async.Run(func(taskCtx context.Context) {
		for _, check := range s.checks() {
			s.runOne(taskCtx, check, userID)
		}
	})
}

// runOne handles a single warmup cache: EXISTS check + Kafka publish
// on miss. Best-effort by design — every failure mode logs and
// returns; the next IDENTIFY retries. Errors are NEVER propagated to
// the caller (the runner-submitted closure has no return), so a
// Kafka blip on one cache cannot affect another cache's check in
// the same Bootstrap call.
func (s *Service) runOne(ctx context.Context, check cacheBootstrapCheck, userID string) {
	key := check.keyFor(userID)

	exists, err := s.cache.Exists(ctx, key)
	if err != nil {
		// Redis transport failure: cache state is unknown. Skip
		// the enqueue (possibly redundant, possibly wrong) and
		// move on. The next IDENTIFY retries.
		// TODO(observability): metric label outcome="redis_error".
		slog.Warn("cache bootstrap: EXISTS failed",
			"cache", check.name, "user_id", userID, "err", err)
		return
	}
	if exists {
		// Cache present — owner already populated it. Nothing to do.
		// TODO(observability): metric label outcome="hit".
		return
	}

	// Cache MISSING — publish a populate-request message directly to
	// the cache's Kafka topic. The envelope below IS the Kafka
	// message payload (bytes go to the broker verbatim), so the
	// shape on the wire is exactly CachePopulateEnvelope.
	envelopeID, err := uuid.NewV7()
	if err != nil {
		// Practically impossible (system entropy failure).
		// TODO(observability): log + metric outcome="uuid_error".
		slog.Error("cache bootstrap: envelope uuid generate failed",
			"cache", check.name, "user_id", userID, "err", err)
		return
	}
	envelope := messaging.CachePopulateEnvelope{
		ID:     envelopeID.String(),
		Action: check.action,
		Data:   messaging.CachePopulateUserData{UserID: userID},
	}
	payloadBytes, err := json.Marshal(envelope)
	if err != nil {
		// Should never happen for a flat struct of strings.
		// TODO(observability): metric label outcome="marshal_error".
		slog.Error("cache bootstrap: marshal envelope failed",
			"cache", check.name, "user_id", userID, "err", err)
		return
	}

	// aggregateID = userID — partitions populate-requests for the
	// same user onto the same Kafka partition (so any per-user
	// ordering downstream is preserved) while spreading distinct
	// users across partitions for parallel consumption.
	if err := s.publisher.Publish(ctx, check.topic, userID, payloadBytes); err != nil {
		// TODO(observability): metric label outcome="kafka_error".
		// TODO(distributed-warmup-deduplication): if the cluster
		// frequently sees duplicate populate-requests for the same
		// user (multi-device or rapid-reconnect), add consumer-side
		// dedupe via a short-TTL Redis marker keyed (userId, topic).
		// Bootstrap stays simple.
		slog.Warn("cache bootstrap: kafka publish failed",
			"cache", check.name, "user_id", userID,
			"topic", check.topic, "err", err)
		return
	}

	// TODO(observability): metric label outcome="miss" (populate
	// requested). At INFO with cache name + userID for now.
	slog.Info("cache bootstrap: populate requested",
		"cache", check.name, "user_id", userID, "topic", check.topic)
}

// Compile-time assertion that Service satisfies the interface.
var _ UserCacheBootstrapService = (*Service)(nil)
