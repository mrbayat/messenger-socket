// Package response provides the standardized builders every event handler
// uses to produce its outbound payload. Centralising construction means
// no handler ever instantiates a domain ResponsePayload literal, and the
// wire shape can evolve in exactly one place.
//
// The builders are package-level generic functions because:
//   - generics resolve at compile time → no reflection, no interface{}
//     boxing on the hot path,
//   - the call site stays a one-liner: response.Success(event, data),
//   - a single literal allocation per call (the returned struct).
package response

import (
	domain "github.com/matfa/api-gateway-websocket/internal/domain/response"
)

// Empty is the canonical no-data shape. Marshalled as `{}` rather than
// omitted so clients can rely on the field's presence.
type Empty = struct{}

// Success builds a response with status=success and the given data.
func Success[T any](event string, data T) domain.ResponsePayload[T] {
	return build(event, domain.StatusSuccess, data)
}

// Error builds a response with status=error and the given data.
func Error[T any](event string, data T) domain.ResponsePayload[T] {
	return build(event, domain.StatusError, data)
}

// Info builds a response with status=info and the given data.
func Info[T any](event string, data T) domain.ResponsePayload[T] {
	return build(event, domain.StatusInfo, data)
}

// Warning builds a response with status=warning and the given data.
func Warning[T any](event string, data T) domain.ResponsePayload[T] {
	return build(event, domain.StatusWarning, data)
}

// SuccessEmpty is a convenience builder for events whose data field must
// serialise as `{}` (HEARTBEAT_ACK is the canonical example).
func SuccessEmpty(event string) domain.ResponsePayload[Empty] {
	return build(event, domain.StatusSuccess, Empty{})
}

// ErrorEmpty mirrors SuccessEmpty for failure responses with no body.
func ErrorEmpty(event string) domain.ResponsePayload[Empty] {
	return build(event, domain.StatusError, Empty{})
}

// build is the single point where every response is born. Centralising
// it means future cross-cutting concerns (correlation id, server
// timestamp) land here without touching call sites.
func build[T any](event string, status domain.StatusType, data T) domain.ResponsePayload[T] {
	return domain.ResponsePayload[T]{
		Event:  event,
		Status: status,
		Data:   data,
	}
}
