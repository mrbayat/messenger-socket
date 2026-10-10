// Package directmessageid fixes the server messageId and timestamp of
// a direct message per (sender, clientMessageId), so a client resend
// is acked, stored and emitted under the same identity as the first
// send.
package directmessageid

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/chat/directmessage"
	domainuuid "socket-gateway-service/internal/domain/uuid"
)

// Assigned is the server identity of one direct message.
type Assigned struct {
	MessageID   string
	TimestampMs int64
	// Reused is true when a previous send of the same clientMessageId
	// already fixed these values.
	Reused bool
}

// Assigner returns the server messageId and timestamp for one send.
// A resend of the same (sender, clientMessageId) gets the same values.
type Assigner interface {
	Assign(ctx context.Context, senderUserID, clientMessageID string) Assigned
}

type Service struct {
	cache port.Cache
	ids   directmessage.MessageIDGenerator
	// ttl (redis.ttl.direct_message_id) must cover a client's resend
	// window. A resend after it gets a new id; the device-event-store
	// still dedups the rows by clientMessageId.
	ttl time.Duration
	now func() time.Time
}

func NewService(cache port.Cache, ids directmessage.MessageIDGenerator, ttl time.Duration) *Service {
	return &Service{cache: cache, ids: ids, ttl: ttl, now: time.Now}
}

// Assign claims the key with SET NX: one round-trip on a first send,
// a second (GET) only on a resend.
//
// Every cache failure returns the fresh values (fail-open), which is
// today's behaviour. Rejecting the send instead would fail every
// message for the length of a cache outage; failing open only risks a
// second id for a resend that lands inside that same outage. Same
// trade-off as the handler's block check.
func (s *Service) Assign(ctx context.Context, senderUserID, clientMessageID string) Assigned {
	fresh := Assigned{MessageID: s.ids.NewMessageID(), TimestampMs: s.now().UnixMilli()}
	key := keys.DirectMessageID(senderUserID, clientMessageID)

	created, err := s.cache.SetNX(ctx, key, encode(fresh), s.ttl)
	if err != nil {
		warn(ctx, "direct-message id: claim failed; using a fresh id", senderUserID, clientMessageID, err)
		return fresh
	}
	if created {
		return fresh
	}

	raw, found, err := s.cache.Get(ctx, key)
	if err != nil {
		warn(ctx, "direct-message id: read failed; using a fresh id", senderUserID, clientMessageID, err)
		return fresh
	}
	if !found {
		warn(ctx, "direct-message id: claimed key vanished; using a fresh id", senderUserID, clientMessageID, nil)
		return fresh
	}
	stored, ok := decode(raw)
	if !ok {
		warn(ctx, "direct-message id: stored value is malformed; using a fresh id", senderUserID, clientMessageID, nil)
		return fresh
	}
	stored.Reused = true
	return stored
}

// encode stores "messageId:timestampMs". A UUIDv7 contains no ':'.
func encode(a Assigned) []byte {
	return []byte(a.MessageID + ":" + strconv.FormatInt(a.TimestampMs, 10))
}

func decode(raw []byte) (Assigned, bool) {
	id, tsRaw, ok := strings.Cut(string(raw), ":")
	if !ok || !domainuuid.IsValidV7(id) {
		return Assigned{}, false
	}
	ts, err := strconv.ParseInt(tsRaw, 10, 64)
	if err != nil || ts <= 0 {
		return Assigned{}, false
	}
	return Assigned{MessageID: id, TimestampMs: ts}, true
}

func warn(ctx context.Context, msg, senderUserID, clientMessageID string, err error) {
	slog.WarnContext(ctx, msg,
		slog.String("sender_id", senderUserID),
		slog.String("client_message_id", clientMessageID),
		slog.Any("err", err),
	)
}

var _ Assigner = (*Service)(nil)
