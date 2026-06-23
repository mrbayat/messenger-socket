// Package typingbroadcaster owns the shared fan-out pipeline for
// realtime typing events. CHAT_TYPING_START and CHAT_TYPING_END (and
// any future typing-shaped event) call into the single method here
// rather than reimplementing "take the caller's recipient set →
// gate on any-online → build personal rooms → broadcast" each time.
//
// Extraction rationale: two distinct events ran the exact same
// pipeline differing only in (a) the outbound payload struct shape
// and (b) the event-name constant. The textbook moment to factor
// out is "two call sites doing the same thing"; we did. Adding a
// third typing-shaped event (e.g., pause) is now one handler + one
// payload struct, with zero new orchestration.
//
// Onion: this package depends only on the application port
// (Emitter), an existing application service (UserOnlineDevicesService),
// the centralised room builder, and the response wrapper. It exposes
// one interface for the use cases to depend on.
package typingbroadcaster

import (
	"context"
	"sync/atomic"

	"golang.org/x/sync/errgroup"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	useronlinedevicessvc "socket-gateway-service/internal/application/service/useronlinedevices"
	"socket-gateway-service/internal/domain/chat/room"
)

// TypingBroadcaster is the application-layer abstraction every
// typing-shaped event broadcasts through.
//
// Why a single method and not one-per-event: typing events are
// shaped identically on the broadcast path (same recipients, same
// fan-out, same wrap-in-response step). Splitting into per-event
// methods would couple the interface to the event catalogue and
// force a change here every time a new typing variant ships.
//
// Why `payload any` rather than generics: the broadcaster is
// intentionally generic over event payloads — two distinct outbound
// shapes today (start carries messageType, end does not), more
// likely tomorrow. Constraining via generics + a Marshaller bound
// would force every payload type into a synthetic interface for
// zero observable benefit; `any` lands at the same JSON path the
// existing Emitter port uses for every other event.
type TypingBroadcaster interface {
	// BroadcastToOtherActiveUsers takes the EXPLICIT recipient set
	// userIds (the caller resolves it — e.g. just the receiverId for a
	// DIRECT chat), concurrently checks whether any of them is online
	// (UserOnlineDevicesService.IsOnline), and — when at least one is —
	// builds the per-recipient personal-room targets, wraps payload in
	// the standard response envelope keyed on eventName, and fans the
	// frame out in a single underlying batch broadcast.
	//
	// No-op early return when userIds is empty or no recipient is
	// online. Validation of payload-specific fields (chatType,
	// messageType, …) is the caller's responsibility — this method
	// trusts the caller has validated its DTO and resolved userIds.
	BroadcastToOtherActiveUsers(
		ctx context.Context,
		chatID string,
		senderID string,
		userIds []string,
		eventName string,
		payload any,
	) error
}

// Service is the canonical implementation.
type Service struct {
	onlineDevices useronlinedevicessvc.UserOnlineDevicesService
	emit          port.Emitter
}

// NewService wires the broadcaster from its two dependencies.
func NewService(
	onlineDevices useronlinedevicessvc.UserOnlineDevicesService,
	emit port.Emitter,
) *Service {
	return &Service{
		onlineDevices: onlineDevices,
		emit:          emit,
	}
}

// BroadcastToOtherActiveUsers implements TypingBroadcaster. The recipient
// set arrives via userIds (resolved by the caller); this method only gates
// the broadcast on whether any of them is online.
func (s *Service) BroadcastToOtherActiveUsers(
	ctx context.Context,
	chatID string,
	senderID string,
	userIds []string,
	eventName string,
	payload any,
) error {
	if len(userIds) == 0 {
		return nil
	}

	// Check IsOnline for every recipient concurrently (errgroup — the
	// codebase's standard fan-out). gctx propagates cancellation: a Redis
	// error from any check cancels the rest. A single online user is
	// enough to warrant the broadcast, so we aggregate into an atomic flag.
	var anyOnline atomic.Bool
	g, gctx := errgroup.WithContext(ctx)
	for _, userID := range userIds {
		g.Go(func() error {
			online, err := s.onlineDevices.IsOnline(gctx, userID)
			if err != nil {
				return err
			}
			if online {
				anyOnline.Store(true)
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}
	if !anyOnline.Load() {
		return nil
	}

	rooms := make([]string, len(userIds))
	for i, u := range userIds {
		rooms[i] = room.UserPersonal(u)
	}

	return s.emit.EmitToRooms(ctx, rooms, response.Success(eventName, payload))
}
