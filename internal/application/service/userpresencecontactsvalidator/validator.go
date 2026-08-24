package userpresencecontactsvalidator

import (
	"errors"
	"fmt"

	domainuuid "socket-gateway-service/internal/domain/uuid"
)

const MaxUserIDs = 20

type Payload struct {
	UserIDs []string
}

type Service struct{}

func NewService() *Service { return &Service{} }

func (Service) Validate(p Payload) error {
	var errs []error

	if len(p.UserIDs) == 0 {
		errs = append(errs, errors.New("userIds: required and must be a non-empty array"))
		return errors.Join(errs...)
	}

	if len(p.UserIDs) > MaxUserIDs {
		errs = append(errs, fmt.Errorf("userIds: count exceeds maximum of %d", MaxUserIDs))
	}

	for i, id := range p.UserIDs {
		if id == "" {
			errs = append(errs, fmt.Errorf("userIds[%d]: required", i))
			continue
		}
		if !domainuuid.IsValidV7(id) {
			errs = append(errs, fmt.Errorf("userIds[%d]: must be a valid uuidv7 (got %q)", i, id))
		}
	}

	return errors.Join(errs...)
}
