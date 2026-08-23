package syncdevicebootstrapcompletedvalidator

import (
	"errors"
	"fmt"
	"strings"

	domainuuid "socket-gateway-service/internal/domain/uuid"
)

type Payload struct {
	SessionID string
}

type Service struct{}

func NewService() *Service { return &Service{} }

func (Service) Validate(p Payload) error {
	sessionID := strings.TrimSpace(p.SessionID)
	if sessionID == "" {
		return errors.New("sessionId: required")
	}
	if !domainuuid.IsValidV7(sessionID) {
		return fmt.Errorf("sessionId: must be a valid uuidv7 (got %q)", p.SessionID)
	}
	return nil
}
