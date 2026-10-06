// Package editdirectmessagepersist persists every per-device event of
// one EDIT_DIRECT_MESSAGE in a single DeviceEventStore AppendBatch call
// and then emits them with the store-assigned seqs.
//
// The handler calls the two steps around its ack:
//
//	Persist (one AppendBatch) → ack to the originating socket → Emit
//
// so a successful ack always means the edit is durable, and every
// emitted deviceEventSeq is the seq the store holds for replay via
// LoadBatch.
//
// Persisted rows:
//
//   - one DIRECT_MESSAGE_EDITED per receiver device (user_id =
//     receiver), skipped entirely when the receiver blocked the sender
//   - one EDIT_DIRECT_MESSAGE_SYNC per sender-companion device except
//     the originating one (user_id = sender)
//
// Payload is the JSON of the INTERNAL deviceevent.DirectMessageEditedPayload
// — the same bytes the replay decoders in editdirectmessagedelivery/wire.go
// and editdirectmessagesendersync/wire.go unmarshal.
//
// NO idempotency_key is sent, unlike directmessagesendpersist: a
// repeated edit request (including a client retry after an error)
// intentionally appends fresh rows with fresh seqs.
package editdirectmessagepersist

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/deviceeventappend"
	"socket-gateway-service/internal/application/service/editdirectmessagedelivery"
	"socket-gateway-service/internal/application/service/editdirectmessagesendersync"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/deviceeventstore"
)

// Input is everything one edit needs to persist and emit.
type Input struct {
	Delivery   directmessage.EditDeliveryDispatchInput
	SenderSync directmessage.EditSenderDeviceSyncInput
	// ReceiverBlocked skips every receiver row and emit.
	ReceiverBlocked bool
}

// Persisted holds the targets of a persisted edit, each stamped with
// its store-assigned seq. The zero value emits nothing.
type Persisted struct {
	receiverUserID string
	senderUserID   string
	receivers      []editdirectmessagedelivery.Target
	companions     []editdirectmessagesendersync.Target
}

// Service orchestrates the persist + emit pair.
type Service struct {
	store      port.DeviceEventStoreClient
	delivery   *editdirectmessagedelivery.Service
	senderSync *editdirectmessagesendersync.Service
}

// NewService wires the orchestrator.
func NewService(
	store port.DeviceEventStoreClient,
	delivery *editdirectmessagedelivery.Service,
	senderSync *editdirectmessagesendersync.Service,
) *Service {
	return &Service{store: store, delivery: delivery, senderSync: senderSync}
}

// Persist appends every target row in ONE AppendBatch call and returns
// them stamped with their seqs. No targets → no RPC and an empty
// Persisted. Any error (RPC, or a response that does not match the
// request one-to-one) means nothing may be acked or emitted.
func (s *Service) Persist(ctx context.Context, in Input) (Persisted, error) {
	var receivers []editdirectmessagedelivery.Target
	if !in.ReceiverBlocked {
		receivers = editdirectmessagedelivery.Targets(in.Delivery)
	}
	companions := editdirectmessagesendersync.Targets(in.SenderSync)

	p := Persisted{
		receiverUserID: in.Delivery.ReceiverUserID,
		senderUserID:   in.SenderSync.SenderUserID,
	}
	if len(receivers)+len(companions) == 0 {
		return p, nil
	}

	entries := make([]deviceeventstore.AppendEntry, 0, len(receivers)+len(companions))
	for _, t := range receivers {
		entry, err := newEntry(t.DeviceID, in.Delivery.ReceiverUserID,
			deviceevent.EventTypeDirectMessageEdited, t.Payload)
		if err != nil {
			return Persisted{}, err
		}
		entries = append(entries, entry)
	}
	for _, t := range companions {
		entry, err := newEntry(t.DeviceID, in.SenderSync.SenderUserID,
			deviceevent.EventTypeDirectMessageEditSync, t.Payload)
		if err != nil {
			return Persisted{}, err
		}
		entries = append(entries, entry)
	}

	events, err := deviceeventappend.Correlate(ctx, s.store, entries)
	if err != nil {
		return Persisted{}, fmt.Errorf("edit-direct-message-persist: %w", err)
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

func newEntry(deviceID, userID string, eventType deviceevent.EventType, payload any) (deviceeventstore.AppendEntry, error) {
	b, err := json.Marshal(payload)
	if err != nil {
		return deviceeventstore.AppendEntry{}, fmt.Errorf("edit-direct-message-persist: marshal %s payload: %w", eventType, err)
	}
	return deviceeventstore.AppendEntry{
		DeviceID:  deviceID,
		UserID:    userID,
		EventType: string(eventType),
		Payload:   b,
	}, nil
}
