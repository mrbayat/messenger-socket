package userpresenceupdatevalidator

import (
	"errors"
	"fmt"
	"strings"

	domainuuid "socket-gateway-service/internal/domain/uuid"
)

type Payload struct {
	UserID string
}

type Service struct{}

func NewService() *Service { return &Service{} }

func (Service) Validate(p Payload) error {
	userID := strings.TrimSpace(p.UserID)
	if userID == "" {
		return errors.New("userId: required")
	}
	if !domainuuid.IsValidV7(userID) {
		return fmt.Errorf("userId: must be a valid uuidv7 (got %q)", p.UserID)
	}
	return nil
}
