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

	accountsvc "github.com/matfa/api-gateway-websocket/internal/application/service/account"
	userblocksvc "github.com/matfa/api-gateway-websocket/internal/application/service/userblock"
	usercontactsvc "github.com/matfa/api-gateway-websocket/internal/application/service/usercontact"
	"github.com/matfa/api-gateway-websocket/internal/domain/account"
	"github.com/matfa/api-gateway-websocket/internal/domain/contact"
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

// CanViewLastSeen implements the 5-step privacy resolver.
//
//	0. Self-check — a user always sees their own last-seen. (0 I/O)
//	1. Concurrent privacy fetch via errgroup. (~1 parallel RTT)
//	2. In-memory `nobody` check. (0 I/O)
//	3. Block check via UserBlockService.IsEitherBlocked. (1 RTT)
//	4. Contacts gate — only if the target's privacy is `contacts`.
//	5. Default — `everyone` allows; any unknown value denies.
//
// Errors from downstream services propagate verbatim; the function
// only returns a synthetic `false` from the policy logic, never from
// a swallowed error.
func (s *Service) CanViewLastSeen(ctx context.Context, viewerUserID, targetUserID string) (bool, error) {
	// Step 0 — validation and self-check. ErrEmptyUserID is local to
	// this service (errors.go) — failing fast spares the goroutine
	// spawn that the parallel privacy fetch would otherwise incur.
	if viewerUserID == "" || targetUserID == "" {
		return false, ErrEmptyUserID
	}
	if viewerUserID == targetUserID {
		return true, nil
	}

	// Step 1 — fetch viewer's and target's privacy settings in
	// parallel. errgroup short-circuits the sibling on first error
	// and threads ctx into both legs.
	g, gctx := errgroup.WithContext(ctx)

	var viewerPrivacy, targetPrivacy account.UserPrivacySettings

	g.Go(func() error {
		var err error
		viewerPrivacy, err = s.accountSvc.GetUserPrivacySettings(gctx, viewerUserID)
		return err
	})
	g.Go(func() error {
		var err error
		targetPrivacy, err = s.accountSvc.GetUserPrivacySettings(gctx, targetUserID)
		return err
	})

	if err := g.Wait(); err != nil {
		return false, err
	}

	// Step 2 — in-memory "nobody" check. Free; placed before the
	// block check so a `nobody` setting saves a Redis round-trip.
	if viewerPrivacy.LastSeenVisibility == account.VisibilityNobody ||
		targetPrivacy.LastSeenVisibility == account.VisibilityNobody {
		return false, nil
	}

	// Step 3 — either-direction block check. One Redis round-trip
	// (Phase 14's MGET-backed implementation).
	blocked, err := s.blockSvc.IsEitherBlocked(ctx, viewerUserID, targetUserID)
	if err != nil {
		return false, err
	}
	if blocked {
		return false, nil
	}

	// Step 4 — contacts gate. Only fires when the target's privacy
	// is `contacts`; we ask whether viewer is in target's contact
	// set (target is the contact-list owner).
	if targetPrivacy.LastSeenVisibility == account.VisibilityContacts {
		return s.contactSvc.HasContact(ctx, targetUserID, viewerUserID, contact.ContactTypeAll)
	}

	// Step 5 — default. `everyone` allows; any other value (zero,
	// unknown future levels) denies. Deny-by-default is the safer
	// posture for a privacy gate — a stale unknown shouldn't leak
	// last-seen data.
	if targetPrivacy.LastSeenVisibility == account.VisibilityEveryone {
		return true, nil
	}
	return false, nil
}
