// Package usersynccontacts is the application-layer fan-out for
// user:sync:contacts. The usercontactsupdated Kafka handler decodes
// and validates the envelope and calls FanOut; this package resolves
// the user's other devices and fans one substrate event per device
// (device_seq + DeviceEventStore persist + RouteToDevice), so an
// offline device receives the contacts on replay after reconnecting.
//
// Onion: depends on EventDispatcher, UserDeviceQueryService, and
// domain types. Kafka topic names never reach this package.
package usersynccontacts

import (
	"context"
	"fmt"
	"strings"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/application/service/userdevicequery"
	"socket-gateway-service/internal/domain/contact"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/messaging"
)

// DeviceEventDispatcher is the substrate dispatch surface this
// package needs. *eventdispatcher.Service is the production
// implementation.
type DeviceEventDispatcher interface {
	DispatchToDevices(ctx context.Context, deviceIDs []string, eventType deviceevent.EventType, payloadBuilders map[string]eventdispatcher.PayloadBuilder, options *eventdispatcher.DispatchOptions) error
}

// Service is the canonical contact.SyncFanOut implementation.
type Service struct {
	dispatcher  DeviceEventDispatcher
	userDevices userdevicequery.UserDeviceQueryService
}

// NewService wires contacts-sync delivery through the device-event
// substrate.
func NewService(dispatcher DeviceEventDispatcher, userDevices userdevicequery.UserDeviceQueryService) *Service {
	return &Service{dispatcher: dispatcher, userDevices: userDevices}
}

// FanOut emits user:sync:contacts via the substrate to every device
// of userID except excludedDeviceID. No other device → nothing is
// dispatched. Blank and duplicate device IDs are skipped. Substrate
// per-device failures are isolated inside EventDispatcher.
func (s *Service) FanOut(ctx context.Context, userID, excludedDeviceID string, contacts []messaging.ContactData) error {
	others, err := s.userDevices.GetOtherUserDeviceIDs(ctx, userID, excludedDeviceID)
	if err != nil {
		return fmt.Errorf("resolve user devices: %w", err)
	}

	payload := toPayload(contacts)
	deviceIDs := make([]string, 0, len(others))
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(others))
	for _, deviceID := range others {
		deviceID = strings.TrimSpace(deviceID)
		if deviceID == "" {
			continue
		}
		if _, dup := builders[deviceID]; dup {
			continue
		}
		deviceIDs = append(deviceIDs, deviceID)
		builders[deviceID] = func() any { return payload }
	}
	if len(deviceIDs) == 0 {
		return nil
	}

	_ = s.dispatcher.DispatchToDevices(
		ctx,
		deviceIDs,
		deviceevent.EventTypeUserSyncContacts,
		builders,
		&eventdispatcher.DispatchOptions{
			Transformer:   toUserSyncContactsWirePayload,
			DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs(deviceIDs, userID),
		},
	)
	return nil
}

func toPayload(contacts []messaging.ContactData) deviceevent.UserSyncContactsPayload {
	out := make([]deviceevent.UserSyncContact, 0, len(contacts))
	for _, c := range contacts {
		out = append(out, deviceevent.UserSyncContact{
			ContactUserID:      c.ContactUserID,
			DirectChatID:       c.DirectChatID,
			ContactPhone:       c.ContactPhone,
			ContactDisplayName: c.ContactDisplayName,
		})
	}
	return deviceevent.UserSyncContactsPayload{Contacts: out}
}

var _ contact.SyncFanOut = (*Service)(nil)
var _ DeviceEventDispatcher = (*eventdispatcher.Service)(nil)
