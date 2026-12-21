package signalkeysevents

// nudgeData is the outbound `data` block of the DEVICE_OPK_LOW frame
// sent to the single device whose one-time prekeys are running low.
// The exact remaining count is deliberately not forwarded; the client
// only needs the nudge.
type nudgeData struct {
	Remaining string `json:"remaining"`
}
