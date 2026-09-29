// Package callpermission is the application-layer authorization service
// that decides whether a caller may place a call to a callee. Pure
// orchestration over three peer ports:
//
//   - UserBlockService    — has the callee blocked the caller?
//   - UserAccountService  — the callee's CallsVisibility setting
//   - UserContactService  — is the caller in the callee's contacts?
//
// Resolution (first match wins):
//
//  1. Callee blocked caller          → CallPermissionBlocked
//  2. CallsVisibility = everyone     → CallPermissionAllowed
//     (an unset / empty value is treated as everyone — the default)
//  3. CallsVisibility = nobody       → CallPermissionDenied
//  4. CallsVisibility = contacts     → Allowed iff caller is in the
//     callee's OWN contacts (callee's outgoing set only; the caller
//     having saved the callee does not count), else Denied
//  5. Any other value                → CallPermissionDenied
//
// Onion: depends only on application-layer interfaces and domain types.
package callpermission

import (
	"context"

	"golang.org/x/sync/errgroup"

	accountsvc "socket-gateway-service/internal/application/service/account"
	userblocksvc "socket-gateway-service/internal/application/service/userblock"
	usercontactsvc "socket-gateway-service/internal/application/service/usercontact"
	"socket-gateway-service/internal/domain/account"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/internal/domain/contact"
)

// CallPermissionService is the surface CALL_START depends on.
type CallPermissionService interface {
	// CanCall resolves the caller→callee call permission. A non-nil
	// error means a downstream lookup failed; the returned permission
	// is then CallPermissionDenied and callers must fail closed.
	CanCall(ctx context.Context, callerUserID, calleeUserID string) (call.CallPermission, error)
}

// Service is the canonical implementation. Stateless beyond the three
// injected ports — concurrent callers are independent.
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

// CanCall implements the resolution order in the package doc. The block
// check and the callee's privacy fetch run concurrently (~1 RTT); the
// contact lookup only runs for CallsVisibility = contacts.
func (s *Service) CanCall(ctx context.Context, callerUserID, calleeUserID string) (call.CallPermission, error) {
	if callerUserID == "" || calleeUserID == "" {
		return call.CallPermissionDenied, ErrEmptyUserID
	}

	var (
		blocked  bool
		settings account.UserPrivacySettings
	)
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		var err error
		blocked, err = s.blockSvc.IsBlocked(gctx, calleeUserID, callerUserID)
		return err
	})
	g.Go(func() error {
		var err error
		settings, err = s.accountSvc.GetUserPrivacySettings(gctx, calleeUserID)
		return err
	})
	if err := g.Wait(); err != nil {
		return call.CallPermissionDenied, err
	}

	if blocked {
		return call.CallPermissionBlocked, nil
	}

	switch settings.CallsVisibility {
	case "", account.VisibilityEveryone:
		return call.CallPermissionAllowed, nil
	case account.VisibilityContacts:
		isContact, err := s.contactSvc.HasContact(ctx, calleeUserID, callerUserID, contact.ContactTypeOutgoing)
		if err != nil {
			return call.CallPermissionDenied, err
		}
		if isContact {
			return call.CallPermissionAllowed, nil
		}
		return call.CallPermissionDenied, nil
	default:
		return call.CallPermissionDenied, nil
	}
}

var _ CallPermissionService = (*Service)(nil)
