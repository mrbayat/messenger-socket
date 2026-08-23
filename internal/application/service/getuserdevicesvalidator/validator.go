package getuserdevicesvalidator

import (
	"errors"
	"fmt"
	"strings"

	domainuuid "socket-gateway-service/internal/domain/uuid"
)

type Service struct{}

func NewService() *Service { return &Service{} }

func (Service) Validate(userID string) error {
	id := strings.TrimSpace(userID)
	if id == "" {
		return errors.New("userId: required")
	}
	if !domainuuid.IsValidV7(id) {
		return fmt.Errorf("userId: must be a valid uuidv7 (got %q)", userID)
	}
	return nil
}
