// Package groupreceiptstatus is the Kafka consumer for
// TopicGroupMessaging. GMS publishes ActionGroupMessageReceiptStatus
// when a receipt tick crosses the delivered (1) or read (2) threshold;
// SENT (0) is never published.
//
// It decodes and validates the envelope, then hands known ticks to
// groupmessaging.ReceiptStatusFanOut, which delivers
// group:message:delivered:sync / group:message:read:sync to every
// device of the sender through the device-event substrate — same
// handler→FanOut split as usercontactsupdated → usersynccontacts.
//
// Onion: depends on the fan-out port and domain types. Sarama never
// reaches this package — kafka.ConsumerRunner strips it before Handle.
package groupreceiptstatus

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/groupmessaging"
	"socket-gateway-service/internal/domain/messaging"
)

const component = "group-receipt-status"

// Handler implements port.TopicHandler for group-messaging.
type Handler struct {
	fanOut groupmessaging.ReceiptStatusFanOut
}

// NewHandler wires the handler from the receipt-status fan-out port.
func NewHandler(fanOut groupmessaging.ReceiptStatusFanOut) *Handler {
	return &Handler{fanOut: fanOut}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicGroupMessaging }

// Handle decodes one receipt-status envelope. Decode failures return
// an error so the runner records them. Unknown action/status are
// logged and return nil so the offset advances. Valid ticks delegate
// to FanOut; device-lookup / persist failures propagate as errors.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	env, err := messaging.DecodeReceiptStatusEnvelope(value)
	fmt.Println(">>>>>>>>>>>>>", "Action : ", env.Action, " MessageID : ", env.Data.MessageID, " SenderUserID : ", env.Data.SenderUserID)
	if err != nil {
		logkit.Error(ctx, "failed to decode Kafka group receipt status", err,
			logkit.Component(component),
		)
		return fmt.Errorf("group-messaging: decode envelope: %w", err)
	}

	if env.Action != messaging.ActionGroupMessageReceiptStatus {
		slog.WarnContext(ctx, "Kafka group-messaging unknown action, skipping",
			slog.String("event.action", env.Action),
			slog.Time("event.timestamp", env.Timestamp),
			logkit.Component(component),
		)
		return nil
	}

	if !messaging.IsKnownReceiptStatus(env.Data.Status) {
		slog.WarnContext(ctx, "Kafka group receipt status unknown status, skipping",
			receiptLogAttrs(env)...)
		return nil
	}

	if env.Data.SenderUserID == "" {
		return fmt.Errorf("group-messaging: missing senderUserId in payload")
	}

	slog.InfoContext(ctx, "Kafka group receipt status received", receiptLogAttrs(env)...)

	if err := h.fanOut.FanOut(ctx, env.Data, env.Timestamp); err != nil {
		return fmt.Errorf("group-messaging: %w", err)
	}
	return nil
}

func receiptLogAttrs(env messaging.ReceiptStatusEnvelope) []any {
	return []any{
		slog.String("event.action", env.Action),
		slog.Uint64("event.status", uint64(env.Data.Status)),
		slog.String("group_id", env.Data.GroupID),
		slog.String("message_id", env.Data.MessageID),
		slog.String("sender_user_id", env.Data.SenderUserID),
		slog.Int("expected_recipient_count", env.Data.ExpectedRecipientCount),
		slog.Time("event.timestamp", env.Timestamp),
		logkit.Component(component),
	}
}

var _ port.TopicHandler = (*Handler)(nil)
