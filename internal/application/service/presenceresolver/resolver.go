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
// This contradicts Phase 15's fail-loud stance BY DESIGN — Phase 15
// answers a policy question (caller wants to know if backend is
// unhealthy); Phase 17 assembles a wire view (caller wants something
// renderable). The exception is localised to this resolver. Future
// observability hooks (counter for "presence resolution fallback")
// land here without changing the contract.
package presenceresolver

import (
	"context"

	privacypolicysvc "github.com/matfa/api-gateway-websocket/internal/application/service/privacypolicy"
	userpresencesvc "github.com/matfa/api-gateway-websocket/internal/application/service/userpresence"
	"github.com/matfa/api-gateway-websocket/internal/domain/presence"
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

// Resolve runs the 3-step algorithm. Self-view (viewer == target)
// bypasses the privacy gate — a user always sees their own presence.
func (s *Service) Resolve(ctx context.Context, viewerUserID, targetUserID string) (presence.ResolvedPresence, error) {
	if viewerUserID == "" || targetUserID == "" {
		return presence.ResolvedPresence{}, ErrEmptyUserID
	}

	// Step 1 — privacy gate, skipped on self-view. Any error or a
	// `false` answer collapses to the hidden shape.
	if viewerUserID != targetUserID {
		allowed, err := s.privacy.CanViewLastSeen(ctx, viewerUserID, targetUserID)
		if err != nil || !allowed {
			return presence.ResolvedPresence{}, nil
		}
	}

	// Step 2 — presence lookup. Errors collapse to the hidden shape.
	p, err := s.presence.GetUserPresence(ctx, targetUserID)
	if err != nil {
		return presence.ResolvedPresence{}, nil
	}

	// Step 3 — map to wire view.
	status := presence.PresenceStatusOffline
	if p.IsOnline {
		status = presence.PresenceStatusOnline
	}
	return presence.ResolvedPresence{
		Status:        &status,
		LastSeenAt:    p.LastSeenAt,
		OnlineDevices: p.OnlineDevices,
	}, nil
}
