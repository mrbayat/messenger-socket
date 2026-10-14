package syncdevicebootstrapcompleted

// completedPayload is the inbound wire shape for
// sync:device:bootstrap:completed.
type completedPayload struct {
	SessionID string `json:"sessionId"`
}

// syncErrorData is the data block of a sync:error frame.
type syncErrorData struct {
	Code string `json:"code"`
}
