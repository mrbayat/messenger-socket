package manager

// ServiceName values are the canonical keys the manager uses to look up
// connections. Each gRPC service the gateway calls gets one constant
// here. Adding a new service = one constant + one Register call in
// the manager constructor + one provider for its ClientConn.
const (
	UserPresence     = "user_presence"
	UserAccount      = "user_account"
	Media            = "media"
	UserDeviceCache  = "user_device_cache"
	DeviceEventStore = "device_event_store"
	MessageState     = "message_state"
	GroupMessaging   = "group_messaging"
	DeviceSync       = "device_sync"
)
