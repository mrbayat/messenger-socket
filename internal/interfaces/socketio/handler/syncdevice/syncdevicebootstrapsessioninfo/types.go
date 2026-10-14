package syncdevicebootstrapsessioninfo

// sessionInfoPayload is the inbound wire shape.
type sessionInfoPayload struct {
	DeviceID string `json:"deviceId"`
}

// sessionInfoData is the outbound response data block.
type sessionInfoData struct {
	SessionID       string `json:"sessionId"`
	PrimaryDeviceID string `json:"primaryDeviceId"`
	NextBatchIndex  int    `json:"nextBatchIndex"`
	TotalBatches    int    `json:"totalBatches"`
	ChatsBatchSize  int    `json:"chatsBatchSize"`
	TargetDeviceID  string `json:"targetDeviceId"`
	Status          string `json:"status"`
}

// syncErrorData is the data block of a sync:error frame.
type syncErrorData struct {
	Code string `json:"code"`
}
