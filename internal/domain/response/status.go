// Package response holds the gateway's outbound wire-format types. Every
// server-to-client frame is a ResponsePayload[T]. Keep this package free
// of transport, codec, or framework imports so it remains the canonical
// shared contract between client and server.
package response

// StatusType is the four-valued enum describing the outcome carried by
// a response. It mirrors the StatusType union from the TypeScript client
// contract so identifiers serialise identically on both sides.
type StatusType string

const (
	StatusSuccess StatusType = "success"
	StatusError   StatusType = "error"
	StatusWarning StatusType = "warning"
	StatusInfo    StatusType = "info"
)
