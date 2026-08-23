package syncdevicebootstrapsessioninfovalidator

import (
	"errors"
	"fmt"
	"strings"

	domainuuid "socket-gateway-service/internal/domain/uuid"
)

type Payload struct {
	DeviceID string
}

type Service struct{}

func NewService() *Service { return &Service{} }

func (Service) Validate(p Payload) error {
	deviceID := strings.TrimSpace(p.DeviceID)
	if deviceID == "" {
		return errors.New("deviceId: required")
	}
	if !domainuuid.IsValidV7(deviceID) {
		return fmt.Errorf("deviceId: must be a valid uuidv7 (got %q)", p.DeviceID)
	}
	return nil
}
