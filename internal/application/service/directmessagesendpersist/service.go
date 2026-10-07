// Package directmessagesendpersist persists every per-device event of
// one DIRECT_MESSAGE_SEND in a single DeviceEventStore AppendBatch call
// and then emits them with the store-assigned seqs.
//
// The handler calls the two steps around its ack:
//
//	Persist (one AppendBatch) → ack to the originating socket → Emit
//
// so a successful ack always means the message is durable, and every
// emitted deviceEventSeq is the seq the store holds for replay via
// LoadBatch.
//
// Persisted rows:
//
//   - one DIRECT_MESSAGE_DELIVERED per receiver device (user_id =
//     receiver), skipped entirely when the receiver blocked the sender
//   - one DIRECT_MESSAGE_SYNC per sender-companion device except the
//     originating one (user_id = sender)
//
// Payload is the JSON of the INTERNAL payload struct — the same bytes
// the replay decoders in directmessagedelivery/wire.go and
// directmessagesendersync/wire.go unmarshal. idempotency_key is
// {clientMessageId}:{deviceId}:{eventType}; clientMessageId is the
// client's own messageId, stable across client resends.
package directmessagesendpersist

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/deviceeventappend"
	"socket-gateway-service/internal/application/service/directmessagedelivery"
	"socket-gateway-service/internal/application/service/directmessagesendersync"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/deviceeventstore"
)

// Input is everything one send needs to persist and emit.
type Input struct {
	// ClientMessageID is the client-supplied messageId (NOT the server
	// UUIDv7); it prefixes every idempotency key.
	ClientMessageID string
	Delivery        directmessage.DeliveryDispatchInput
	SenderSync      directmessage.SenderDeviceSyncInput
	// ReceiverBlocked skips every receiver row and emit.
	ReceiverBlocked bool
}

// Persisted holds the targets of a persisted send, each stamped with
// its store-assigned seq. The zero value emits nothing.
type Persisted struct {
	receiverUserID string
	senderUserID   string
	receivers      []directmessagedelivery.Target
	companions     []directmessagesendersync.Target
}

// Service orchestrates the persist + emit pair.
type Service struct {
	store      port.DeviceEventStoreClient
	delivery   *directmessagedelivery.Service
	senderSync *directmessagesendersync.Service
}

// NewService wires the orchestrator.
func NewService(
	store port.DeviceEventStoreClient,
	delivery *directmessagedelivery.Service,
	senderSync *directmessagesendersync.Service,
) *Service {
	return &Service{store: store, delivery: delivery, senderSync: senderSync}
}

// IdempotencyKey builds the AppendBatch idempotency key of one row.
func IdempotencyKey(clientMessageID, deviceID string, eventType deviceevent.EventType) string {
	return clientMessageID + ":" + deviceID + ":" + string(eventType)
}

// Persist appends every target row in ONE AppendBatch call and returns
// them stamped with their seqs. No targets → no RPC and an empty
// Persisted. Any error (RPC, or a response that does not match the
// request one-to-one) means nothing may be acked or emitted; the
// client's resend reuses the same idempotency keys.
func (s *Service) Persist(ctx context.Context, in Input) (Persisted, error) {
	buildStart := time.Now()
	var receivers []directmessagedelivery.Target
	if !in.ReceiverBlocked {
		receivers = directmessagedelivery.Targets(in.Delivery)
	}
	companions := directmessagesendersync.Targets(in.SenderSync)

	p := Persisted{
		receiverUserID: in.Delivery.ReceiverUserID,
		senderUserID:   in.SenderSync.SenderUserID,
	}
	if len(receivers)+len(companions) == 0 {
		return p, nil
	}

	entries := make([]deviceeventstore.AppendEntry, 0, len(receivers)+len(companions))
	for _, t := range receivers {
		entry, err := newEntry(in.ClientMessageID, t.DeviceID, in.Delivery.ReceiverUserID,
			deviceevent.EventTypeDirectMessageDelivered, t.Payload)
		if err != nil {
			return Persisted{}, err
		}
		entries = append(entries, entry)
	}
	for _, t := range companions {
		entry, err := newEntry(in.ClientMessageID, t.DeviceID, in.SenderSync.SenderUserID,
			deviceevent.EventTypeDirectMessageSync, t.Payload)
		if err != nil {
			return Persisted{}, err
		}
		entries = append(entries, entry)
	}

	buildDur := time.Since(buildStart)

	appendStart := time.Now()
	events, err := deviceeventappend.Correlate(ctx, s.store, entries)
	appendDur := time.Since(appendStart)
	slog.InfoContext(ctx, "direct-message-send-persist: timing",
		slog.String("client_message_id", in.ClientMessageID),
		slog.Int("rows", len(entries)),
		slog.Int("receiver_rows", len(receivers)),
		slog.Int("companion_rows", len(companions)),
		slog.Float64("build_ms", float64(buildDur.Microseconds())/1000),
		slog.Float64("append_batch_ms", float64(appendDur.Microseconds())/1000),
		slog.Bool("ok", err == nil),
	)
	if err != nil {
		return Persisted{}, fmt.Errorf("direct-message-send-persist: %w", err)
	}

	for i := range receivers {
		receivers[i].Seq = events[i].DeviceSeq
	}
	for j := range companions {
		companions[j].Seq = events[len(receivers)+j].DeviceSeq
	}
	p.receivers = receivers
	p.companions = companions
	return p, nil
}

// Emit sends the persisted receiver and companion events in parallel
// and returns once both fanouts finished. Best-effort: the events are
// already durable, so a failed emit is recovered by replay.
func (s *Service) Emit(ctx context.Context, p Persisted) {
	var wg sync.WaitGroup
	if len(p.receivers) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.delivery.EmitAssigned(ctx, p.receiverUserID, p.receivers)
		}()
	}
	if len(p.companions) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.senderSync.EmitAssigned(ctx, p.senderUserID, p.companions)
		}()
	}
	wg.Wait()
}

func newEntry(clientMessageID, deviceID, userID string, eventType deviceevent.EventType, payload any) (deviceeventstore.AppendEntry, error) {
	b, err := json.Marshal(payload)
	if err != nil {
		return deviceeventstore.AppendEntry{}, fmt.Errorf("direct-message-send-persist: marshal %s payload: %w", eventType, err)
	}
	return deviceeventstore.AppendEntry{
		DeviceID:       deviceID,
		UserID:         userID,
		EventType:      string(eventType),
		Payload:        b,
		IdempotencyKey: IdempotencyKey(clientMessageID, deviceID, eventType),
	}, nil
}
