// Package usercontact is the application-layer service that returns a
// user's effective contact set, with blocked users always removed.
//
// Two modes:
//
//   - ContactTypeOutgoing: SMEMBERS on the outgoing-contact set runs
//     in parallel (errgroup) with the blocked-users fetch; the final
//     set is `outgoing − blocked`.
//   - ContactTypeAll: SMEMBERS on outgoing + incoming in a single
//     pipelined round-trip runs in parallel (errgroup) with the
//     blocked-users fetch; the final set is `(outgoing ∪ incoming) − blocked`.
//
// Both modes apply the blocked filter — block-list semantics are a
// privacy invariant, not a per-mode option.
//
// Onion: depends on the application Cache and UserBlockService ports
// only. The Redis driver and goroutine plumbing live behind those
// ports and never cross this boundary.
//
// Future optimization seam (NOT implemented):
//   - For HasContact on hot users, a small in-process LRU keyed by
//     ownerUserID (TTL ~seconds) avoids re-fetching the full set.
//   - A targeted SISMEMBER on outgoing (and incoming, in `all` mode)
//     plus a blocked-set check answers HasContact without
//     materialising the full union.
//   Both pay only after profiling shows HasContact is a hotspot.
package usercontact

import (
	"context"

	"golang.org/x/sync/errgroup"

	"github.com/matfa/api-gateway-websocket/internal/application/cache/keys"
	"github.com/matfa/api-gateway-websocket/internal/application/port"
	userblocksvc "github.com/matfa/api-gateway-websocket/internal/application/service/userblock"
	"github.com/matfa/api-gateway-websocket/internal/domain/contact"
)

// UserContactService is the reusable surface for contact-graph
// queries. Interface exists so future consumers depend on the
// abstraction.
type UserContactService interface {
	GetContacts(ctx context.Context, userID string, contactType contact.ContactType) (map[string]struct{}, error)
	HasContact(ctx context.Context, ownerUserID, targetUserID string, contactType contact.ContactType) (bool, error)
}

// Service is the canonical implementation. Stateless beyond the
// injected dependencies — concurrent callers are independent.
type Service struct {
	cache    port.Cache
	blockSvc userblocksvc.UserBlockService
}

// NewService wires the service from its two dependencies.
func NewService(cache port.Cache, blockSvc userblocksvc.UserBlockService) *Service {
	return &Service{cache: cache, blockSvc: blockSvc}
}

// GetContacts resolves the effective contact set for userID. Always
// returns a non-nil map; callers can do membership lookups without
// nil checks even on empty results.
func (s *Service) GetContacts(ctx context.Context, userID string, contactType contact.ContactType) (map[string]struct{}, error) {
	if userID == "" {
		return nil, contact.ErrEmptyUserID
	}
	if !contactType.IsValid() {
		return nil, contact.ErrInvalidContactType
	}
	switch contactType {
	case contact.ContactTypeOutgoing:
		return s.fetchOutgoing(ctx, userID)
	case contact.ContactTypeAll:
		return s.fetchAll(ctx, userID)
	default:
		// Unreachable given IsValid above; defensive default keeps
		// future enum additions explicit.
		return nil, contact.ErrInvalidContactType
	}
}

// HasContact reports whether targetUserID is in ownerUserID's
// effective contact set under contactType. Composes GetContacts (no
// duplicated fetch path); errors propagate verbatim — never silently
// false.
func (s *Service) HasContact(ctx context.Context, ownerUserID, targetUserID string, contactType contact.ContactType) (bool, error) {
	if targetUserID == "" {
		return false, contact.ErrEmptyTargetUserID
	}
	// ownerUserID's emptiness and contactType validity are enforced
	// by GetContacts; no double-check here.
	set, err := s.GetContacts(ctx, ownerUserID, contactType)
	if err != nil {
		return false, err
	}
	_, ok := set[targetUserID]
	return ok, nil
}

// fetchOutgoing reads the outgoing-contact set in parallel with the
// blocked-users fetch and subtracts the latter from the former.
//
// The cache call is SMembers (not SMembersBatch with a single-element
// slice) — pipelining one command pays serialization overhead for no
// benefit. The blocked fetch is the same path used by fetchAll, so
// both modes share the privacy invariant.
func (s *Service) fetchOutgoing(ctx context.Context, userID string) (map[string]struct{}, error) {
	g, gctx := errgroup.WithContext(ctx)

	var (
		members []string
		blocked map[string]struct{}
	)

	g.Go(func() error {
		var err error
		members, err = s.cache.SMembers(gctx, keys.ContactsOutgoing(userID))
		return err
	})

	g.Go(func() error {
		var err error
		blocked, err = s.blockSvc.ListBlockedUsers(gctx, userID)
		return err
	})

	if err := g.Wait(); err != nil {
		return nil, err
	}
	return mergeAndStripBlocked([][]string{members}, blocked), nil
}

// fetchAll runs the two cache reads in a single pipelined round-trip
// concurrently with the blocked-users fetch. Both legs observe ctx
// cancellation; the first error short-circuits the sibling.
func (s *Service) fetchAll(ctx context.Context, userID string) (map[string]struct{}, error) {
	g, gctx := errgroup.WithContext(ctx)

	var (
		batch   [][]string
		blocked map[string]struct{}
	)

	g.Go(func() error {
		var err error
		batch, err = s.cache.SMembersBatch(gctx, []string{
			keys.ContactsOutgoing(userID),
			keys.ContactsIncoming(userID),
		})
		return err
	})

	g.Go(func() error {
		var err error
		blocked, err = s.blockSvc.ListBlockedUsers(gctx, userID)
		return err
	})

	if err := g.Wait(); err != nil {
		return nil, err
	}
	// batch[0] = outgoing, batch[1] = incoming — positional, matching
	// the order we queued.
	return mergeAndStripBlocked(batch, blocked), nil
}

// mergeAndStripBlocked unions every input slice into one pre-sized
// set and removes blocked ids. Shared by both fetch paths so the
// privacy invariant lives in exactly one place.
func mergeAndStripBlocked(contactSets [][]string, blocked map[string]struct{}) map[string]struct{} {
	total := 0
	for _, s := range contactSets {
		total += len(s)
	}
	set := make(map[string]struct{}, total)
	for _, members := range contactSets {
		for _, m := range members {
			set[m] = struct{}{}
		}
	}
	for b := range blocked {
		delete(set, b)
	}
	return set
}
