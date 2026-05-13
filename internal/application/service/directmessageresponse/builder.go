// Package directmessageresponse is the application-layer assembler
// for the DIRECT_MESSAGE_SEND success acknowledgment. It composes
// two small primitives (MessageIDGenerator, BucketCalculator) into
// the envelope the handler emits back to the originating socket.
//
// Onion: depends only on the domain (directmessage interfaces +
// DTOs, event-name constants). The UUID library lives behind the
// infrastructure-side MessageIDGenerator implementation; this
// package never imports it directly.
package directmessageresponse

import (
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/directmessage"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
)

// secondsPerDay is the bucket granularity. The spec pins this to
// one day; promoting it to config is explicitly out of scope.
const secondsPerDay int64 = 24 * 60 * 60

// millisecondThreshold replicates the upstream JS reference's
// ms-vs-s auto-detection. Any timestamp greater than 1e12 is
// treated as milliseconds and divided by 1000; smaller values are
// treated as seconds. 1e12 corresponds to seconds-since-1970 of
// ~31,688 years post-epoch — comfortably above any real ts in
// seconds, comfortably below any real ts in milliseconds — so the
// threshold reliably disambiguates without configuration. Do NOT
// change this threshold without coordinating with the upstream
// producer; the buckets must line up byte-for-byte across services.
const millisecondThreshold int64 = 1_000_000_000_000

// DayBucketCalculator implements directmessage.BucketCalculator
// using one-day buckets indexed from the Unix epoch. Pure
// function; safe for concurrent use; no allocations.
type DayBucketCalculator struct{}

// NewDayBucketCalculator constructs the calculator.
func NewDayBucketCalculator() *DayBucketCalculator {
	return &DayBucketCalculator{}
}

// BucketFor returns the day-index for ts. Auto-detects whether the
// input is milliseconds or seconds via the millisecondThreshold
// branch — replicates the JS reference exactly.
//
// Negative timestamps are not a realistic case for messenger
// traffic (a client claiming to send a message in 1969 is broken
// upstream); we don't add explicit floor logic for them because
// Go integer division truncates toward zero, which matches
// Math.floor for non-negative operands. The validator's required-
// timestamp check (zero is rejected) covers the typical missing-
// timestamp case before BucketFor is ever called.
func (*DayBucketCalculator) BucketFor(ts int64) int64 {
	var seconds int64
	if ts > millisecondThreshold {
		seconds = ts / 1000
	} else {
		seconds = ts
	}
	return seconds / secondsPerDay
}

// Compile-time assertion.
var _ directmessage.BucketCalculator = (*DayBucketCalculator)(nil)

// Service implements directmessage.DirectMessageSendResponseBuilder.
// Stateless once constructed; safe for concurrent use.
type Service struct {
	ids     directmessage.MessageIDGenerator
	buckets directmessage.BucketCalculator
}

// NewService wires the builder from its two dependencies.
func NewService(
	ids directmessage.MessageIDGenerator,
	buckets directmessage.BucketCalculator,
) *Service {
	return &Service{ids: ids, buckets: buckets}
}

// Build assembles the success-path envelope from the validated
// inbound payload. Generates the messageId EXACTLY ONCE and
// computes the bucket EXACTLY ONCE per call — the handler must
// call this method once per request and reuse the returned
// envelope for the single emit.
//
// Field-mapping invariants (also documented on
// DirectMessageSendResponseData):
//   - Data.MessageID       ← s.ids.NewMessageID()  (server's UUIDv7)
//   - Data.ClientMessageID ← p.MessageID           (client's original)
//   - Data.Bucket          ← s.buckets.BucketFor(p.Timestamp)
//   - Data.ChatID          ← p.ChatID              (passthrough)
func (s *Service) Build(p directmessage.DirectChatMessagePayload) directmessage.DirectMessageSendResponseEnvelope {
	return directmessage.DirectMessageSendResponseEnvelope{
		Event:  event.DirectMessageSendResponse,
		Status: directmessage.StatusSuccess,
		Data: directmessage.DirectMessageSendResponseData{
			ChatID:          p.ChatID,
			MessageID:       s.ids.NewMessageID(),
			Bucket:          s.buckets.BucketFor(p.Timestamp),
			ClientMessageID: p.MessageID,
		},
	}
}

// Compile-time assertion.
var _ directmessage.DirectMessageSendResponseBuilder = (*Service)(nil)
