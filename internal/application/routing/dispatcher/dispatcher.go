// Package dispatcher provides the cutover-facing facade that wraps
// MessageRouter + LocalSocketDispatcher into a single handler dependency.
//
// Call sites currently inject Emitter / DeviceEventEmitter / RoomJoiner.
// After cutover they inject one Dispatcher instead:
//   - ACK / response to the originating socket → EmitLocal
//   - user-addressed fan-out → RouteToUser / RouteToUsers
//   - device-addressed fan-out → RouteToDevice
//
// RoomJoiner is not part of this facade — room membership is dropped at
// the lifecycle hooks (Register/Deregister), not re-expressed here.
//
// Additive cutover package: does not modify Phase 5 domain/usecase/infra
// implementations. Payload is opaque JSON bytes on the wire; the router
// never inspects it. MessageID is allocated here so producers need not.
package dispatcher

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/routing"
)

// Dispatcher is the single handler-facing port that replaces Emitter and
// DeviceEventEmitter for directed delivery. Methods take `any` payloads
// (same as the old emitters) and marshal them to JSON before routing /
// local emit.
type Dispatcher interface {
	// EmitLocal delivers payload to a socket on THIS node only (ACKs /
	// request-response). If the socket is not local, the call is a
	// best-effort no-op (nil) — the client already disconnected.
	EmitLocal(ctx context.Context, socketID string, payload any) error

	// RouteToUser delivers payload to every live session of one user.
	RouteToUser(ctx context.Context, userID string, payload any) error

	// RouteToUsers delivers payload to every live session of each listed
	// user. Empty userIDs is a no-op.
	RouteToUsers(ctx context.Context, userIDs []string, payload any) error

	// RouteToDevice delivers payload to live sessions of one (user, device).
	RouteToDevice(ctx context.Context, userID, deviceID string, payload any) error

	// Route is the escape hatch for callers that already built an
	// OutboundMessage (MessageID / Recipients / Payload set).
	Route(ctx context.Context, msg routing.OutboundMessage) (routing.DeliveryOutcome, error)
}

// Facade implements Dispatcher over the frozen routing ports.
type Facade struct {
	router port.MessageRouter
	local  port.LocalSocketDispatcher
	ids    port.IDGenerator
	clock  port.Clock
}

// New constructs the facade. ids allocates MessageID / TraceID; clock
// stamps CreatedAt (inject fixedClock in tests).
func New(router port.MessageRouter, local port.LocalSocketDispatcher, ids port.IDGenerator, clock port.Clock) *Facade {
	return &Facade{router: router, local: local, ids: ids, clock: clock}
}

var _ Dispatcher = (*Facade)(nil)

// EmitLocal marshals payload and emits on this node only.
func (f *Facade) EmitLocal(ctx context.Context, socketID string, payload any) error {
	_, err := f.EmitLocalChecked(ctx, socketID, payload)
	return err
}

// EmitLocalChecked marshals payload, emits on this node only, and
// reports whether the target socket was found locally. Streaming
// handlers use found == false to abort upstream work immediately when
// a client disconnects.
func (f *Facade) EmitLocalChecked(ctx context.Context, socketID string, payload any) (bool, error) {
	if socketID == "" {
		return false, fmt.Errorf("dispatcher: empty socket id")
	}
	raw, name, err := marshalPayload(payload)
	if err != nil {
		return false, fmt.Errorf("dispatcher: marshal local payload: %w", err)
	}
	found, err := f.local.EmitLocal(ctx, routing.SocketID(socketID), name, raw)
	if err != nil {
		return found, fmt.Errorf("dispatcher: emit local %s: %w", socketID, err)
	}
	return found, nil
}

// RouteToUser routes to Recipient{UserID}.
func (f *Facade) RouteToUser(ctx context.Context, userID string, payload any) error {
	if userID == "" {
		return fmt.Errorf("dispatcher: empty user id")
	}
	_, err := f.routeRecipients(ctx, payload, []routing.Recipient{{UserID: routing.UserID(userID)}})
	return err
}

// RouteToUsers routes to one Recipient per userID.
func (f *Facade) RouteToUsers(ctx context.Context, userIDs []string, payload any) error {
	if len(userIDs) == 0 {
		return nil
	}
	recipients := make([]routing.Recipient, 0, len(userIDs))
	for _, u := range userIDs {
		if u == "" {
			return fmt.Errorf("dispatcher: empty user id in userIDs")
		}
		recipients = append(recipients, routing.Recipient{UserID: routing.UserID(u)})
	}
	_, err := f.routeRecipients(ctx, payload, recipients)
	return err
}

// RouteToDevice routes to Recipient{UserID, DeviceID}.
func (f *Facade) RouteToDevice(ctx context.Context, userID, deviceID string, payload any) error {
	if userID == "" {
		return fmt.Errorf("dispatcher: empty user id")
	}
	if deviceID == "" {
		return fmt.Errorf("dispatcher: empty device id")
	}
	outcome, err := f.routeRecipients(ctx, payload, []routing.Recipient{{
		UserID:   routing.UserID(userID),
		DeviceID: routing.DeviceID(deviceID),
	}})
	if err != nil {
		return err
	}
	// Resolve misses used to be silent here (Route returns nil even when
	// Targets==0). HEARTBEAT still works in that window because it is
	// EmitLocal; RouteToDevice does not. Surface it so callers like
	// notifyWebDevice can see the drop in logs.
	if outcome.Targets == 0 {
		reason := routing.MissNoConnection
		if len(outcome.Misses) > 0 {
			reason = outcome.Misses[0].Reason
		}
		slog.Warn("dispatcher: RouteToDevice resolved no live session",
			"user_id", userID,
			"device_id", deviceID,
			"miss_reason", reason,
			"miss_count", len(outcome.Misses))
	}
	return nil
}

// Route delegates to the underlying MessageRouter unchanged. msg.Payload
// must be valid JSON.
func (f *Facade) Route(ctx context.Context, msg routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	if !json.Valid(msg.Payload) {
		return routing.DeliveryOutcome{}, fmt.Errorf("dispatcher: route: %w", errInvalidJSON)
	}
	return f.router.Route(ctx, msg)
}

func (f *Facade) routeRecipients(ctx context.Context, payload any, recipients []routing.Recipient) (routing.DeliveryOutcome, error) {
	raw, name, err := marshalPayload(payload)
	if err != nil {
		return routing.DeliveryOutcome{}, fmt.Errorf("dispatcher: marshal route payload: %w", err)
	}
	outcome, err := f.router.Route(ctx, routing.OutboundMessage{
		MessageID:  f.ids.NewMessageID(),
		Payload:    raw,
		Recipients: recipients,
		CreatedAt:  f.clock.Now(),
		TraceID:    f.ids.NewTraceID(),
		Event:      name,
	})
	if err != nil {
		return outcome, err
	}
	return outcome, nil
}

// eventNamer is implemented by envelopes that know their own event name
// (response.ResponsePayload), so it need not be parsed back out of the
// encoded bytes.
type eventNamer interface {
	EventName() string
}

var errInvalidJSON = errors.New("payload is not valid JSON")

// marshalPayload encodes any → []byte and resolves the event name that
// labels delivery telemetry. []byte and json.RawMessage pass through
// unchanged so callers that already serialized stay zero-copy; they must be
// valid JSON because the inter-node envelope embeds them verbatim. Payloads
// that cannot name themselves are decoded once here, per message, instead
// of once per target socket at the destination.
func marshalPayload(payload any) ([]byte, string, error) {
	switch v := payload.(type) {
	case nil:
		return nil, "", fmt.Errorf("nil payload")
	case []byte:
		if !json.Valid(v) {
			return nil, "", errInvalidJSON
		}
		return v, event.NameFromPayload(v), nil
	case json.RawMessage:
		if !json.Valid(v) {
			return nil, "", errInvalidJSON
		}
		return []byte(v), event.NameFromPayload(v), nil
	case eventNamer:
		raw, err := json.Marshal(v)
		if err != nil {
			return nil, "", err
		}
		// A nil *ResponsePayload encodes as null and cannot be asked its name.
		if bytes.Equal(raw, nullJSON) {
			return raw, event.MessageChannel, nil
		}
		if name := v.EventName(); name != "" {
			return raw, name, nil
		}
		return raw, event.MessageChannel, nil
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return nil, "", err
		}
		return raw, event.NameFromPayload(raw), nil
	}
}

var nullJSON = []byte("null")

// systemClock is the production Clock when callers do not inject one.
type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

// NewWithSystemClock is a convenience constructor for composition roots
// that do not already hold a Clock.
func NewWithSystemClock(router port.MessageRouter, local port.LocalSocketDispatcher, ids port.IDGenerator) *Facade {
	return New(router, local, ids, systemClock{})
}
