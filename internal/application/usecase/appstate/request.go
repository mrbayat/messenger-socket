package appstate

import "socket-gateway-service/internal/application/socketsession"

// Request is the inbound app:state payload. AppState is optional:
// empty / omitted defaults to "foreground" (same contract as
// IDENTIFY's appState). Only unrecognized non-empty values are
// rejected.
type Request struct {
	AppState string `json:"appState"`
}

// Validate reports whether AppState is accepted. Empty is valid
// (defaults to foreground). Unrecognized strings fail.
func (r Request) Validate() bool {
	_, ok := socketsession.ParseAppState(r.AppState)
	return ok
}

// Active returns the session Active flag implied by AppState.
// Empty → foreground → true. Call Validate first for unrecognized
// values; those map to false here.
func (r Request) Active() bool {
	active, ok := socketsession.ParseAppState(r.AppState)
	return ok && active
}
