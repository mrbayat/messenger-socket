// Package getgroupmembersonline counts how many of the given targets
// are privacy-visible ONLINE for a viewer. Shared by group:chat:join
// (async push of group:members:online); there is no standalone
// inbound Socket.IO event. Callers own roster / membership; this
// package only ResolveMany + count.
//
// Empty targets → onlineCount 0 (success). Not web-gated.
package getgroupmembersonline

import (
	"context"

	"socket-gateway-service/internal/application/service/presenceresolver"
	"socket-gateway-service/internal/domain/presence"
)

// UseCase is the reusable surface callers (group:chat:join) depend on.
type UseCase interface {
	Execute(ctx context.Context, viewerUserID string, targets []string) (Result, error)
}

// Result is the use-case outcome. OnlineCount is other members
// privacy-visible as ONLINE to the viewer (targets as given).
type Result struct {
	OnlineCount int
}

// Service is the canonical implementation.
type Service struct {
	presence presenceresolver.PresenceResolver
}

// NewService wires the use case from PresenceResolver.
func NewService(presenceSvc presenceresolver.PresenceResolver) *Service {
	return &Service{presence: presenceSvc}
}

// Execute returns how many of targets look ONLINE to viewerUserID.
// targets should already exclude the viewer. Empty targets → 0.
func (s *Service) Execute(ctx context.Context, viewerUserID string, targets []string) (Result, error) {
	if len(targets) == 0 {
		return Result{OnlineCount: 0}, nil
	}

	resolved, err := s.presence.ResolveMany(ctx, viewerUserID, targets)
	if err != nil {
		return Result{}, err
	}

	count := 0
	for _, r := range resolved {
		if r.Status != nil && *r.Status == presence.PresenceStatusOnline {
			count++
		}
	}
	return Result{OnlineCount: count}, nil
}
