// Package privacypolicy is the application-layer authorization service
// that decides whether a viewer is allowed to see a target user's
// privacy-gated data (last-seen for now; profile photo / status /
// read receipts to follow). Pure orchestration — zero infrastructure
// code lives here; the service composes three peer ports:
//
//   - UserAccountService  — privacy settings (Phase 8)
//   - UserBlockService    — either-direction block check (Phase 14)
//   - UserContactService  — contact membership (Phase 13)
//
// Onion: the service depends on three application-layer interfaces.
// None of them depend on it (no cycles). The Redis driver, gRPC
// stack, and codec details live behind those interfaces.
//
// Future expansion: CanViewProfilePhoto, CanViewStatus, and
// CanViewReadReceipts slot in as sibling methods that follow the same
// algorithm — only the visibility field consulted on the target's
// privacy settings differs. When the second method lands, the
// algorithm can be promoted to a parameterised helper. Until then,
// inlining keeps each method self-evident.
//
// Future optimization seam (NOT implemented): for hot (viewer, target)
// pairs, a small short-TTL LRU keyed by both ids could collapse the
// common case to zero downstream calls. Privacy/block/contact data
// changes infrequently, so a few-second TTL is realistic — but
// premature without profiling, and a stale "allow" on a privacy gate
// is the wrong direction to err.
package privacypolicy

import (
	"context"

	"golang.org/x/sync/errgroup"

	accountsvc "socket-gateway-service/internal/application/service/account"
	userblocksvc "socket-gateway-service/internal/application/service/userblock"
	usercontactsvc "socket-gateway-service/internal/application/service/usercontact"
	"socket-gateway-service/internal/domain/account"
	"socket-gateway-service/internal/domain/contact"
)

// PrivacyPolicyService is the reusable surface every privacy-gated
// feature consumes. The interface exists so future consumers depend
// on the abstraction (and so a stub can be injected in tests once
// those land).
type PrivacyPolicyService interface {
	// CanViewLastSeen reports whether viewerUserID is allowed to see
	// targetUserID's last-seen timestamp under the gateway's privacy
	// rules. See the package doc for the resolution algorithm.
	CanViewLastSeen(ctx context.Context, viewerUserID, targetUserID string) (bool, error)

	// CanViewLastSeenMany is the batch form of CanViewLastSeen. Returns
	// map[targetUserID]bool. Empty targetUserIDs returns an empty
	// non-nil map with no I/O. Errors from downstream services
	// propagate verbatim.
	CanViewLastSeenMany(ctx context.Context, viewerUserID string, targetUserIDs []string) (map[string]bool, error)
}

// Service is the canonical implementation. Stateless beyond the
// three injected ports — concurrent callers are independent.
type Service struct {
	accountSvc accountsvc.UserAccountService
	blockSvc   userblocksvc.UserBlockService
	contactSvc usercontactsvc.UserContactService
}

// NewService wires the service from its three peer ports.
func NewService(
	accountSvc accountsvc.UserAccountService,
	blockSvc userblocksvc.UserBlockService,
	contactSvc usercontactsvc.UserContactService,
) *Service {
	return &Service{
		accountSvc: accountSvc,
		blockSvc:   blockSvc,
		contactSvc: contactSvc,
	}
}

// CanViewLastSeen delegates to CanViewLastSeenMany. The wrapper owns
// the single-pair empty-ID contract (either ID empty → ErrEmptyUserID)
// because CanViewLastSeenMany only validates the viewer.
func (s *Service) CanViewLastSeen(ctx context.Context, viewerUserID, targetUserID string) (bool, error) {
	if viewerUserID == "" || targetUserID == "" {
		return false, ErrEmptyUserID
	}
	results, err := s.CanViewLastSeenMany(ctx, viewerUserID, []string{targetUserID})
	if err != nil {
		return false, err
	}
	return results[targetUserID], nil
}

// CanViewLastSeenMany implements the 5-step privacy resolver for N
// targets with conditional batch I/O:
//
//	0. Self-check — a user always sees their own last-seen. (0 I/O)
//	1. Concurrent batch privacy fetch + batch block check. (~1 parallel RTT)
//	2. In-memory `nobody` + block filter; collect contacts candidates.
//	3. Conditional batch contact check (only targets with visibility=contacts).
//	4. `everyone` allows; any unknown value denies.
//
// Errors from downstream services propagate verbatim; the function
// only returns a synthetic `false` from the policy logic, never from
// a swallowed error.
func (s *Service) CanViewLastSeenMany(ctx context.Context, viewerUserID string, targetUserIDs []string) (map[string]bool, error) {
	if viewerUserID == "" {
		return nil, ErrEmptyUserID
	}
	if len(targetUserIDs) == 0 {
		return make(map[string]bool), nil
	}

	result := make(map[string]bool, len(targetUserIDs))

	// Separate self-view from real targets. Skip empty target IDs —
	// the single-user wrapper validates emptiness before delegating;
	// batch callers that pass "" get a silent skip (no map entry).
	realTargets := make([]string, 0, len(targetUserIDs))
	seen := make(map[string]struct{}, len(targetUserIDs))
	for _, tid := range targetUserIDs {
		if tid == "" {
			continue
		}
		if tid == viewerUserID {
			result[tid] = true
			continue
		}
		if _, ok := seen[tid]; ok {
			continue
		}
		seen[tid] = struct{}{}
		realTargets = append(realTargets, tid)
	}

	if len(realTargets) == 0 {
		return result, nil
	}

	// Step 1 — batch privacy fetch (viewer + all real targets) in
	// parallel with the batch block check.
	allUsersForPrivacy := make([]string, 0, len(realTargets)+1)
	allUsersForPrivacy = append(allUsersForPrivacy, viewerUserID)
	allUsersForPrivacy = append(allUsersForPrivacy, realTargets...)

	var (
		privacyMap map[string]account.UserPrivacySettings
		blockMap   map[string]bool
	)

	g, gCtx := errgroup.WithContext(ctx)

	g.Go(func() error {
		var err error
		privacyMap, err = s.accountSvc.GetUsersPrivacySettingsMany(gCtx, allUsersForPrivacy)
		return err
	})

	g.Go(func() error {
		var err error
		blockMap, err = s.blockSvc.IsEitherBlockedMany(gCtx, viewerUserID, realTargets)
		return err
	})

	if err := g.Wait(); err != nil {
		return nil, err
	}

	// Step 2 — in-memory "nobody" + block check; collect contacts-gate candidates.
	viewerPrivacy := privacyMap[viewerUserID]
	viewerIsNobody := viewerPrivacy.LastSeenVisibility == account.VisibilityNobody

	needContactCheck := make([]string, 0)

	for _, tid := range realTargets {
		if viewerIsNobody {
			result[tid] = false
			continue
		}

		targetPrivacy := privacyMap[tid]

		if targetPrivacy.LastSeenVisibility == account.VisibilityNobody {
			result[tid] = false
			continue
		}

		if blockMap[tid] {
			result[tid] = false
			continue
		}

		// Contacts gate — target owns the list; we ask whether viewer
		// is in target's contacts (same semantic as single-user
		// HasContact(target, viewer)).
		if targetPrivacy.LastSeenVisibility == account.VisibilityContacts {
			needContactCheck = append(needContactCheck, tid)
			continue
		}

		if targetPrivacy.LastSeenVisibility == account.VisibilityEveryone {
			result[tid] = true
			continue
		}

		// Unknown value — deny by default.
		result[tid] = false
	}

	// Step 3 — conditional batch contact check. Skipped entirely when
	// no target has visibility=contacts.
	if len(needContactCheck) > 0 {
		contactMap, err := s.contactSvc.IsViewerInTargetsContacts(ctx, viewerUserID, needContactCheck, contact.ContactTypeAll)
		if err != nil {
			return nil, err
		}
		for _, tid := range needContactCheck {
			result[tid] = contactMap[tid]
		}
	}

	return result, nil
}
