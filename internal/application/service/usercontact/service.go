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
	"slices"

	"golang.org/x/sync/errgroup"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	userblocksvc "socket-gateway-service/internal/application/service/userblock"
	"socket-gateway-service/internal/domain/contact"
)

// UserContactService is the reusable surface for contact-graph
// queries. Interface exists so future consumers depend on the
// abstraction.
type UserContactService interface {
	GetContacts(ctx context.Context, userID string, contactType contact.ContactType) (map[string]struct{}, error)
	HasContact(ctx context.Context, ownerUserID, targetUserID string, contactType contact.ContactType) (bool, error)

	// IsViewerInTargetsContacts reports, for each targetUserID, whether
	// viewerUserID is in that target's effective contact set under
	// contactType. This is the reverse of HasContact's single-owner
	// shape — each target is the contact-list owner. Used by batch
	// privacy checks where visibility=contacts requires "is viewer in
	// target's contacts?". Empty targetUserIDs returns an empty
	// non-nil map with no I/O. At most two Redis round-trips
	// (contact sets + block sets) regardless of N.
	IsViewerInTargetsContacts(ctx context.Context, viewerUserID string, targetUserIDs []string, contactType contact.ContactType) (map[string]bool, error)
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

// IsViewerInTargetsContacts is the reverse batch form of HasContact:
// for each target, "does target have viewer in their contact set?".
//
// Implementation — two Redis round-trips regardless of N:
//  1. SMembersBatch on every target's contact-set key(s)
//     (outgoing, or outgoing+incoming for ContactTypeAll).
//  2. SMembersBatch on every target's block-set key (privacy
//     invariant: blocked users are stripped from the effective set).
// Then in-memory: for each target, result[tid] = viewer ∈ (contacts − blocked).
func (s *Service) IsViewerInTargetsContacts(ctx context.Context, viewerUserID string, targetUserIDs []string, contactType contact.ContactType) (map[string]bool, error) {
	if viewerUserID == "" {
		return nil, contact.ErrEmptyUserID
	}
	if !contactType.IsValid() {
		return nil, contact.ErrInvalidContactType
	}
	if len(targetUserIDs) == 0 {
		return make(map[string]bool), nil
	}

	result := make(map[string]bool, len(targetUserIDs))

	realTargets := make([]string, 0, len(targetUserIDs))
	seen := make(map[string]struct{}, len(targetUserIDs))
	for _, tid := range targetUserIDs {
		if tid == "" {
			return nil, contact.ErrEmptyUserID
		}
		if _, ok := seen[tid]; ok {
			continue
		}
		seen[tid] = struct{}{}
		realTargets = append(realTargets, tid)
	}

	// Build contact-set keys positionally. For ContactTypeAll each
	// target contributes two keys (outgoing, incoming); for outgoing
	// only one. Track the stride so we can slice results back per target.
	var contactKeys []string
	keysPerTarget := 1
	switch contactType {
	case contact.ContactTypeOutgoing:
		contactKeys = make([]string, 0, len(realTargets))
		for _, tid := range realTargets {
			contactKeys = append(contactKeys, keys.ContactsOutgoing(tid))
		}
	case contact.ContactTypeAll:
		keysPerTarget = 2
		contactKeys = make([]string, 0, len(realTargets)*2)
		for _, tid := range realTargets {
			contactKeys = append(contactKeys,
				keys.ContactsOutgoing(tid),
				keys.ContactsIncoming(tid),
			)
		}
	default:
		return nil, contact.ErrInvalidContactType
	}

	blockKeys := make([]string, len(realTargets))
	for i, tid := range realTargets {
		blockKeys[i] = keys.UserBlockList(tid)
	}

	g, gctx := errgroup.WithContext(ctx)

	var (
		contactSets [][]string
		blockSets   [][]string
	)

	g.Go(func() error {
		var err error
		contactSets, err = s.cache.SMembersBatch(gctx, contactKeys)
		return err
	})

	g.Go(func() error {
		var err error
		blockSets, err = s.cache.SMembersBatch(gctx, blockKeys)
		return err
	})

	if err := g.Wait(); err != nil {
		return nil, err
	}

	for i, tid := range realTargets {
		// Strip blocked: if the target has blocked the viewer, the
		// viewer is not in the effective contact set — same invariant
		// as mergeAndStripBlocked / HasContact.
		blocked := false
		for _, m := range blockSets[i] {
			if m == viewerUserID {
				blocked = true
				break
			}
		}
		if blocked {
			result[tid] = false
			continue
		}

		base := i * keysPerTarget
		inContacts := false
		for j := 0; j < keysPerTarget; j++ {
			if slices.Contains(contactSets[base+j], viewerUserID) {
				inContacts = true
				break
			}
		}
		result[tid] = inContacts
	}

	return result, nil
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
