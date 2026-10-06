// Package usercontactsupdated is the application-layer handler for
// the user-contacts-updated Kafka topic. It consumes one message,
// decodes and validates the envelope, and hands the contacts list to
// the contact.SyncFanOut port, which delivers user:sync:contacts to
// the user's OTHER devices (excluding the device that triggered the
// update) through the device-event substrate.
//
// Onion: depends only on domain ports and types. Sarama types never
// reach this package.
package usercontactsupdated

import (
	"context"
	"errors"
	"fmt"

	"socket-gateway-service/internal/domain/contact"
	"socket-gateway-service/internal/domain/messaging"
)

// Handler implements port.TopicHandler for the user-contacts-updated
// topic. Stateless beyond its injected dependencies — the runner
// constructs one and reuses it across the consumer-group session.
type Handler struct {
	fanOut contact.SyncFanOut
}

// NewHandler wires the handler from its dependencies.
func NewHandler(fanOut contact.SyncFanOut) *Handler {
	return &Handler{fanOut: fanOut}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicUserContactsUpdated }

// Handle decodes one envelope of UserContactsUpdatedData and fans
// user:sync:contacts out to every device of the user except DeviceID.
// Each target device gets its own device_seq and the event is
// persisted, so an offline device receives it on replay. Returns an
// error on decode failure, missing userId, device-lookup failure, or
// persist failure; the runner logs and skips per the documented
// commit policy.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	env, err := messaging.DecodeEnvelope[messaging.UserContactsUpdatedData](value)
	if err != nil {
		return fmt.Errorf("user-contacts-updated: decode envelope: %w", err)
	}
	userID := env.Data.UserID
	if userID == "" {
		return errors.New("user-contacts-updated: missing userId in payload")
	}

	fmt.Println(">>>>>>>>>>>>", env.Data)
	if err := h.fanOut.FanOut(ctx, userID, env.Data.DeviceID, env.Data.NewContacts); err != nil {
		return fmt.Errorf("user-contacts-updated: %w", err)
	}
	return nil
}
