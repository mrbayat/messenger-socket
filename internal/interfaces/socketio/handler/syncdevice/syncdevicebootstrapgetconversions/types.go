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
// the stored conversations blob for one batch.
type conversionsData struct {
	SessionID     string          `json:"sessionId"`
	BatchIndex    int             `json:"batchIndex"`
	Conversations json.RawMessage `json:"conversations"`
}

// syncErrorData is the data block of a sync:error frame.
type syncErrorData struct {
	Code string `json:"code"`
}
