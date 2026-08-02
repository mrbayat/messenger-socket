// Package presenceresolver is the application-layer orchestrator that
// produces a privacy-aware view of a user's presence. It composes:
//
//   - PrivacyPolicyService.CanViewLastSeen (Phase 15)
//   - UserPresenceService.GetUserPresence  (Phase 12)
//
// …and folds the result into presence.ResolvedPresence — the unified
// wire shape used by CHAT_JOIN_ACK, user:presence:update, and every
// future presence-aware event.
//
// Onion: depends on two application-layer service interfaces and on
// domain types only. No infrastructure imports.
//
// Error-handling stance — DELIBERATE EXCEPTION to the project's
// fail-loud rule:
//
// The resolver's contract is to produce a renderable view for a fast
// realtime emit. A transient Redis/gRPC blip should show "no info"
// (the hidden shape) rather than fail the whole event. Branching
// every event handler on every downstream error path would explode
// complexity for no end-user benefit. So:
//
//   - Validation errors (empty IDs)              → returned via error.
//   - CanViewLastSeen / GetUserPresence errors   → folded into
//                                                  ResolvedPresence{}
//                                                  (hidden shape),
//                                                  error == nil.
//   - Visibility denied                          → same hidden shape,
//                                                  error == nil.
//
// ResolveMany is the exception's exception: batch callers may want
// different degradation policy, so it propagates downstream errors.
// The single-user Resolve wrapper preserves the fold-to-hidden
// contract by catching ResolveMany errors.
//
// This contradicts Phase 15's fail-loud stance BY DESIGN — Phase 15
// answers a policy question (caller wants to know if backend is
// unhealthy); Phase 17 assembles a wire view (caller wants something
// renderable). The exception is localised to this resolver. Future
// observability hooks (counter for "presence resolution fallback")
// land here without changing the contract.
package presenceresolver

import (
	"context"

	"golang.org/x/sync/errgroup"

	privacypolicysvc "socket-gateway-service/internal/application/service/privacypolicy"
	userpresencesvc "socket-gateway-service/internal/application/service/userpresence"
	"socket-gateway-service/internal/domain/presence"
)

// PresenceResolver is the reusable surface every presence-aware
// event consumes. The interface exists so future consumers depend on
// the abstraction (and so a stub can be injected in tests once those
// land).
type PresenceResolver interface {
	// Resolve returns the privacy-aware view of targetUserID's presence
	// as observed by viewerUserID. See the package doc for error
	// semantics.
	Resolve(ctx context.Context, viewerUserID, targetUserID string) (presence.ResolvedPresence, error)

	// ResolveMany returns privacy-aware presence views for many
	// targets as observed by viewerUserID. Downstream errors
	// propagate — callers choose their own degradation. Empty
	// targetUserIDs returns an empty non-nil map with no I/O.
	ResolveMany(ctx context.Context, viewerUserID string, targetUserIDs []string) (map[string]presence.ResolvedPresence, error)
}

// Service is the canonical implementation. Stateless beyond the two
// injected ports.
type Service struct {
	privacy  privacypolicysvc.PrivacyPolicyService
	presence userpresencesvc.UserPresenceService
}

// NewService wires the resolver from its two ports.
func NewService(
	privacy privacypolicysvc.PrivacyPolicyService,
	presenceSvc userpresencesvc.UserPresenceService,
) *Service {
	return &Service{privacy: privacy, presence: presenceSvc}
}

// Resolve delegates to ResolveMany. Downstream errors are folded into
// the hidden shape to preserve the single-user contract documented at
// the package level.
func (s *Service) Resolve(ctx context.Context, viewerUserID, targetUserID string) (presence.ResolvedPresence, error) {
	if viewerUserID == "" || targetUserID == "" {
		return presence.ResolvedPresence{}, ErrEmptyUserID
	}
	results, err := s.ResolveMany(ctx, viewerUserID, []string{targetUserID})
	if err != nil {
		// Fold to hidden shape — preserve existing error semantics.
		return presence.ResolvedPresence{}, nil
	}
	if r, ok := results[targetUserID]; ok {
		return r, nil
	}
	return presence.ResolvedPresence{}, nil
}

// ResolveMany runs privacy check and presence lookup in parallel for
// every target, then assembles privacy-filtered wire views in memory.
//
// Privacy may deny some users; presence is fetched for all and
// filtered after. This trades a few extra Redis reads for one fewer
// sequential phase — acceptable because presence reads are cheap
// (pipelined SCARD/GET).
func (s *Service) ResolveMany(ctx context.Context, viewerUserID string, targetUserIDs []string) (map[string]presence.ResolvedPresence, error) {
	if viewerUserID == "" {
		return nil, ErrEmptyUserID
	}
	if len(targetUserIDs) == 0 {
		return make(map[string]presence.ResolvedPresence), nil
	}

	for _, tid := range targetUserIDs {
		if tid == "" {
			return nil, ErrEmptyUserID
		}
	}

	var (
		allowed     map[string]bool
		presenceMap map[string]presence.UserPresence
	)

	g, gCtx := errgroup.WithContext(ctx)

	g.Go(func() error {
		var err error
		allowed, err = s.privacy.CanViewLastSeenMany(gCtx, viewerUserID, targetUserIDs)
		return err
	})

	g.Go(func() error {
		var err error
		presenceMap, err = s.presence.GetUsersPresenceMany(gCtx, targetUserIDs)
		return err
	})

	if err := g.Wait(); err != nil {
		// ResolveMany propagates errors (unlike single Resolve which
		// folds them into hidden shape). The caller decides degradation.
		return nil, err
	}

	results := make(map[string]presence.ResolvedPresence, len(targetUserIDs))
	for _, tid := range targetUserIDs {
		if !allowed[tid] {
			results[tid] = presence.ResolvedPresence{} // hidden shape
			continue
		}

		p := presenceMap[tid]
		status := presence.PresenceStatusOffline
		if p.IsOnline {
			status = presence.PresenceStatusOnline
		}
		results[tid] = presence.ResolvedPresence{
			Status:        &status,
			LastSeenAt:    p.LastSeenAt,
			OnlineDevices: p.OnlineDevices,
		}
	}

	return results, nil
}
