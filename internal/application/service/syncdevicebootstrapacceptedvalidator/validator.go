package syncdevicebootstrapacceptedvalidator

import (
	"errors"
	"fmt"
	"strings"

	domainuuid "socket-gateway-service/internal/domain/uuid"
)

type Payload struct {
	SessionID      string
	TargetDeviceID string
	ChatsCount     *int
}

type Service struct{}

func NewService() *Service { return &Service{} }

func (Service) Validate(p Payload) error {
	var errs []error

	sessionID := strings.TrimSpace(p.SessionID)
	if sessionID == "" {
		errs = append(errs, errors.New("sessionId: required"))
	} else if !domainuuid.IsValidV7(sessionID) {
		errs = append(errs, fmt.Errorf("sessionId: must be a valid uuidv7 (got %q)", p.SessionID))
	}

	targetDeviceID := strings.TrimSpace(p.TargetDeviceID)
	if targetDeviceID == "" {
		errs = append(errs, errors.New("targetDeviceId: required"))
	}

	if p.ChatsCount == nil {
		errs = append(errs, errors.New("chatsCount: required"))
	} else if *p.ChatsCount < 0 {
		errs = append(errs, errors.New("chatsCount: must be non-negative"))
	}

	return errors.Join(errs...)
}
