package port

import "errors"

// ErrSendBufferFull is returned by Connection.Send when the per-connection
// outbound queue is saturated. The caller is expected to drop or close.
var ErrSendBufferFull = errors.New("port: connection send buffer full")

// ErrConnectionClosed is returned when an operation targets a closed
// connection.
var ErrConnectionClosed = errors.New("port: connection closed")

// ErrUnauthorized is returned by Authenticator implementations when a token
// fails verification. The transport layer maps this to a clean handshake
// rejection.
var ErrUnauthorized = errors.New("port: unauthorized")

// ErrUnknownEvent is the sentinel returned by EventRegistry.Dispatch when no
// handler is registered for the event name and the registry is configured
// to surface (rather than silently drop) unknown events.
var ErrUnknownEvent = errors.New("port: unknown event")
