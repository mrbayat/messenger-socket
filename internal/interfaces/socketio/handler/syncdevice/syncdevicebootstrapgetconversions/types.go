package syncdevicebootstrapgetconversions

import "encoding/json"

// getConversionsPayload is the inbound wire shape for
// sync:device:bootstrap:get:conversions.
//
// BatchIndex is a *int so a missing field is distinguishable from 0.
type getConversionsPayload struct {
	SessionID  string `json:"sessionId"`
	BatchIndex *int   `json:"batchIndex"`
}

// conversionsData is the data block of the success response that relays
// the stored batch blob. Conversations is always present (array).
// ClientState is included only when the mobile uploaded it on batch 1.
type conversionsData struct {
	SessionID     string          `json:"sessionId"`
	BatchIndex    int             `json:"batchIndex"`
	Conversations json.RawMessage `json:"conversations"`
	ClientState   json.RawMessage `json:"clientState,omitempty"`
}

// syncErrorData is the data block of a sync:error frame.
type syncErrorData struct {
	Code string `json:"code"`
}
