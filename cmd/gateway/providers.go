package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/matfagroup/otelkit/logkit"

	groupeventhandler "socket-gateway-service/internal/application/messaging/groupevent"
	groupreceiptstatushandler "socket-gateway-service/internal/application/messaging/groupreceiptstatus"
	keybundleopklowhandler "socket-gateway-service/internal/application/messaging/keybundleopklow"
	mediaeventhandler "socket-gateway-service/internal/application/messaging/mediaevent"
	sendnotificationconsumer "socket-gateway-service/internal/application/messaging/sendnotification"
	useraccountsettingshandler "socket-gateway-service/internal/application/messaging/useraccountsettings"
	userblockingeventshandler "socket-gateway-service/internal/application/messaging/userblockingevents"
	usercontactsupdatedhandler "socket-gateway-service/internal/application/messaging/usercontactsupdated"
	userdeviceschangedhandler "socket-gateway-service/internal/application/messaging/userdeviceschanged"
	userpresencehandler "socket-gateway-service/internal/application/messaging/userpresence"
	userprofilepictureeventshandler "socket-gateway-service/internal/application/messaging/userprofilepictureevents"
	userautheventshandler "socket-gateway-service/internal/application/messaging/userauthevents"
	usersessionslogoutrequestedhandler "socket-gateway-service/internal/application/messaging/usersessionslogoutrequested"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/routing/dispatcher"
	routingport "socket-gateway-service/internal/application/routing/port"
	adminonlinedevicesvc "socket-gateway-service/internal/application/service/adminonlinedevice"
	archivechatsyncsvc "socket-gateway-service/internal/application/service/archivechatsync"
	callincomingpersistsvc "socket-gateway-service/internal/application/service/callincomingpersist"
	callstatesvc "socket-gateway-service/internal/application/service/callstate"
	chatfoldersyncsvc "socket-gateway-service/internal/application/service/chatfoldersync"
	chatlockstatesyncsvc "socket-gateway-service/internal/application/service/chatlockstatesync"
	devicebootstrapsvc "socket-gateway-service/internal/application/service/devicebootstrap"
	directmessageclearsyncsvc "socket-gateway-service/internal/application/service/directmessageclearsync"
	directmessagedeletechatsyncsvc "socket-gateway-service/internal/application/service/directmessagedeletechatsync"
	directmessagedeleteforeveryonesyncsvc "socket-gateway-service/internal/application/service/directmessagedeleteforeveryonesync"
	directmessagedeleteformesyncsvc "socket-gateway-service/internal/application/service/directmessagedeleteformesync"
	directmessagedeliverysvc "socket-gateway-service/internal/application/service/directmessagedelivery"
	directmessageidsvc "socket-gateway-service/internal/application/service/directmessageid"
	directmessagesendersyncsvc "socket-gateway-service/internal/application/service/directmessagesendersync"
	editdirectmessagedeliverysvc "socket-gateway-service/internal/application/service/editdirectmessagedelivery"
	editdirectmessagesendersyncsvc "socket-gateway-service/internal/application/service/editdirectmessagesendersync"
	pinchatsyncsvc "socket-gateway-service/internal/application/service/pinchatsync"
	presencesubscribersvc "socket-gateway-service/internal/application/service/presencesubscriber"
	groupmessagereceiptsvc "socket-gateway-service/internal/application/service/groupmessagereceipt"
	sessionlogoutsvc "socket-gateway-service/internal/application/service/sessionlogout"
	usersynccontactssvc "socket-gateway-service/internal/application/service/usersynccontacts"
	wireregistrysvc "socket-gateway-service/internal/application/service/wiretransformerregistry"
	appstateuc "socket-gateway-service/internal/application/usecase/appstate"
	disconnectuc "socket-gateway-service/internal/application/usecase/disconnect"
	"socket-gateway-service/internal/application/usecase/heartbeat"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/event"
	ratelimitdomain "socket-gateway-service/internal/domain/ratelimit"
	"socket-gateway-service/internal/infrastructure/config"
	kafkainfra "socket-gateway-service/internal/infrastructure/messaging/kafka"
	"socket-gateway-service/internal/infrastructure/routing/localdispatch"
	"socket-gateway-service/internal/infrastructure/routing/missreporter"
	routingmodule "socket-gateway-service/internal/infrastructure/routing/module"
	"socket-gateway-service/internal/infrastructure/routing/pubsub"
	socketioinfra "socket-gateway-service/internal/infrastructure/socketio"
	uuidinfra "socket-gateway-service/internal/infrastructure/uuid"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
	resumeaccesstokenhandler "socket-gateway-service/internal/interfaces/socketio/handler/auth/resumeaccesstoken"
	callaccepthandler "socket-gateway-service/internal/interfaces/socketio/handler/call/callaccept"
	callconnectwebrtchandler "socket-gateway-service/internal/interfaces/socketio/handler/call/callconnectwebrtc"
	callconsumehandler "socket-gateway-service/internal/interfaces/socketio/handler/call/callconsume"
	callgetproducershandler "socket-gateway-service/internal/interfaces/socketio/handler/call/callgetproducers"
	calljoinwithwebrtchandler "socket-gateway-service/internal/interfaces/socketio/handler/call/calljoinwithwebrtc"
	callleavedhandler "socket-gateway-service/internal/interfaces/socketio/handler/call/callleaved"
	callmutetogglehandler "socket-gateway-service/internal/interfaces/socketio/handler/call/callmutetoggle"
	callproducehandler "socket-gateway-service/internal/interfaces/socketio/handler/call/callproduce"
	callreconnectedhandler "socket-gateway-service/internal/interfaces/socketio/handler/call/callreconnected"
	callrejecthandler "socket-gateway-service/internal/interfaces/socketio/handler/call/callreject"
	callrestarticehandler "socket-gateway-service/internal/interfaces/socketio/handler/call/callrestartice"
	callringingacceptedhandler "socket-gateway-service/internal/interfaces/socketio/handler/call/callringingaccepted"
	callsetpreferredlayershandler "socket-gateway-service/internal/interfaces/socketio/handler/call/callsetpreferredlayers"
	callstarthandler "socket-gateway-service/internal/interfaces/socketio/handler/call/callstart"
	callstatushandler "socket-gateway-service/internal/interfaces/socketio/handler/call/callstatus"
	chatfoldersynchandler "socket-gateway-service/internal/interfaces/socketio/handler/chat/chatfoldersync"
	chatlockstatesynchandler "socket-gateway-service/internal/interfaces/socketio/handler/chat/chatlockstatesync"
	chattypingendhandler "socket-gateway-service/internal/interfaces/socketio/handler/chat/chattypingend"
	chattypingstarthandler "socket-gateway-service/internal/interfaces/socketio/handler/chat/chattypingstart"
	lockchathandler "socket-gateway-service/internal/interfaces/socketio/handler/chat/lockchat"
	unlockchathandler "socket-gateway-service/internal/interfaces/socketio/handler/chat/unlockchat"
	getmydeviceshandler "socket-gateway-service/internal/interfaces/socketio/handler/device/getmydevices"
	getmyfulldeviceshandler "socket-gateway-service/internal/interfaces/socketio/handler/device/getmyfulldevices"
	getuserdeviceshandler "socket-gateway-service/internal/interfaces/socketio/handler/device/getuserdevices"
	archivechatsynchandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/archivechatsync"
	chatjoinhandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/chatjoin"
	chatleavehandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/chatleave"
	directmessageclearsynchandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/directmessageclearsync"
	directmessagedeletechatsynchandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/directmessagedeletechatsync"
	directmessagedeleteforeveryonesynchandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/directmessagedeleteforeveryonesync"
	directmessagedeleteformesynchandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/directmessagedeleteformesync"
	directmessagedeliveredackhandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/directmessagedeliveredack"
	directmessageseenackhandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/directmessageseenack"
	directmessagesendhandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/directmessagesend"
	editdirectmessagehandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/editdirectmessage"
	pinchatmessagehandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/pinchatmessage"
	pinchatsynchandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/pinchatsync"
	unpinchatmessagehandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/unpinchatmessage"
	cleargroupmessageshandler "socket-gateway-service/internal/interfaces/socketio/handler/groupchat/cleargroupmessages"
	deletegroupmessagehandler "socket-gateway-service/internal/interfaces/socketio/handler/groupchat/deletegroupmessage"
	editgroupmessagehandler "socket-gateway-service/internal/interfaces/socketio/handler/groupchat/editgroupmessage"
	getgroupdeviceshandler "socket-gateway-service/internal/interfaces/socketio/handler/groupchat/getgroupdevices"
	getgroupfencehandler "socket-gateway-service/internal/interfaces/socketio/handler/groupchat/getgroupfence"
	getgroupunreadhandler "socket-gateway-service/internal/interfaces/socketio/handler/groupchat/getgroupunread"
	getsenderkeyshandler "socket-gateway-service/internal/interfaces/socketio/handler/groupchat/getsenderkeys"
	groupchatjoinhandler "socket-gateway-service/internal/interfaces/socketio/handler/groupchat/groupchatjoin"
	groupchatleavehandler "socket-gateway-service/internal/interfaces/socketio/handler/groupchat/groupchatleave"
	ackgroupmessagedeliveredhandler "socket-gateway-service/internal/interfaces/socketio/handler/groupchat/ackgroupmessagedelivered"
	ackgroupmessagereadhandler "socket-gateway-service/internal/interfaces/socketio/handler/groupchat/ackgroupmessageread"
	getgroupmessageinfohandler "socket-gateway-service/internal/interfaces/socketio/handler/groupchat/getgroupmessageinfo"
	hidegroupmessagehandler "socket-gateway-service/internal/interfaces/socketio/handler/groupchat/hidegroupmessage"
	listgroupmessageshandler "socket-gateway-service/internal/interfaces/socketio/handler/groupchat/listgroupmessages"
	putsenderkeyshandler "socket-gateway-service/internal/interfaces/socketio/handler/groupchat/putsenderkeys"
	registergroupdevicehandler "socket-gateway-service/internal/interfaces/socketio/handler/groupchat/registergroupdevice"
	sendgroupmessagehandler "socket-gateway-service/internal/interfaces/socketio/handler/groupchat/sendgroupmessage"
	appstatehandler "socket-gateway-service/internal/interfaces/socketio/handler/presence/appstate"
	userpresencecontactshandler "socket-gateway-service/internal/interfaces/socketio/handler/presence/userpresencecontacts"
	userpresenceupdatehandler "socket-gateway-service/internal/interfaces/socketio/handler/presence/userpresenceupdate"
	devicesyncnexthandler "socket-gateway-service/internal/interfaces/socketio/handler/syncdevice/devicesyncnext"
	syncdevicebootstrapacceptedhandler "socket-gateway-service/internal/interfaces/socketio/handler/syncdevice/syncdevicebootstrapaccepted"
	syncdevicebootstrapbatchhandler "socket-gateway-service/internal/interfaces/socketio/handler/syncdevice/syncdevicebootstrapbatch"
	syncdevicebootstrapcompletedhandler "socket-gateway-service/internal/interfaces/socketio/handler/syncdevice/syncdevicebootstrapcompleted"
	syncdevicebootstrapgetconversionshandler "socket-gateway-service/internal/interfaces/socketio/handler/syncdevice/syncdevicebootstrapgetconversions"
	syncdevicebootstrapsessioninfohandler "socket-gateway-service/internal/interfaces/socketio/handler/syncdevice/syncdevicebootstrapsessioninfo"
	syncdevicerequestbootstraphandler "socket-gateway-service/internal/interfaces/socketio/handler/syncdevice/syncdevicerequestbootstrap"
	"socket-gateway-service/internal/interfaces/socketio/lanes"
	// TODO(cleanup): temporary IDENTIFY handler — remove this import,
	// the param, and the slice entry when the identify package is
	// deleted.
	"github.com/zishang520/socket.io/v2/socket"
	identifyhandler "socket-gateway-service/internal/interfaces/socketio/identify"
)

// provideSocketIOServer extracts the underlying *socket.Server from our
// wrapper so routing (localdispatch / module) and other consumers that
// depend only on the library type do not need to know about our wrapper.
func provideSocketIOServer(s *socketioinfra.Server) *socket.Server {
	return s.IO()
}

// provideNilSocketIOAdapter returns nil so NewServer keeps the in-memory
// adapter. Cross-node fan-out is directed routing (handoff §1 / step 5
// deleted the Redis Socket.IO adapter).
func provideNilSocketIOAdapter() socket.AdapterConstructor {
	return nil
}

// provideRegistrars collects every event handler so the installer can
// wire them in one pass. Adding a new event = add a parameter and
// append it to the slice.
func provideRegistrars(
	hb *socketiohandler.HeartbeatHandler,
	cj *chatjoinhandler.Handler,
	cl *chatleavehandler.Handler,
	cts *chattypingstarthandler.Handler,
	cte *chattypingendhandler.Handler,
	cs *callstarthandler.Handler,
	cr *callrejecthandler.Handler,
	cra *callringingacceptedhandler.Handler,
	ca *callaccepthandler.Handler,
	cjw *calljoinwithwebrtchandler.Handler,
	ccnw *callconnectwebrtchandler.Handler,
	cri *callrestarticehandler.Handler,
	cp *callproducehandler.Handler,
	ccon *callconsumehandler.Handler,
	cspl *callsetpreferredlayershandler.Handler,
	cgp *callgetproducershandler.Handler,
	cmt *callmutetogglehandler.Handler,
	cst *callstatushandler.Handler,
	crc *callreconnectedhandler.Handler,
	clv *callleavedhandler.Handler,
	dms *directmessagesendhandler.Handler,
	dmda *directmessagedeliveredackhandler.Handler,
	dmsa *directmessageseenackhandler.Handler,
	dmdfm *directmessagedeleteformesynchandler.Handler,
	dmdfe *directmessagedeleteforeveryonesynchandler.Handler,
	dmcs *directmessageclearsynchandler.Handler,
	dmdc *directmessagedeletechatsynchandler.Handler,
	edm *editdirectmessagehandler.Handler,
	pcm *pinchatmessagehandler.Handler,
	ucm *unpinchatmessagehandler.Handler,
	lck *lockchathandler.Handler,
	ulk *unlockchathandler.Handler,
	pcs *pinchatsynchandler.Handler,
	acs *archivechatsynchandler.Handler,
	cfs *chatfoldersynchandler.Handler,
	cls *chatlockstatesynchandler.Handler,
	upu *userpresenceupdatehandler.Handler,
	upc *userpresencecontactshandler.Handler,
	aps *appstatehandler.Handler,
	dsn *devicesyncnexthandler.Handler,
	gmd *getmydeviceshandler.Handler,
	gud *getuserdeviceshandler.Handler,
	gmfd *getmyfulldeviceshandler.Handler,
	gj *groupchatjoinhandler.Handler,
	gl *groupchatleavehandler.Handler,
	ggf *getgroupfencehandler.Handler,
	gsm *sendgroupmessagehandler.Handler,
	gsk *getsenderkeyshandler.Handler,
	psk *putsenderkeyshandler.Handler,
	rgd *registergroupdevicehandler.Handler,
	ggd *getgroupdeviceshandler.Handler,
	dgm *deletegroupmessagehandler.Handler,
	hgm *hidegroupmessagehandler.Handler,
	egm *editgroupmessagehandler.Handler,
	cgm *cleargroupmessageshandler.Handler,
	ggu *getgroupunreadhandler.Handler,
	lgm *listgroupmessageshandler.Handler,
	agd *ackgroupmessagedeliveredhandler.Handler,
	agr *ackgroupmessagereadhandler.Handler,
	gmi *getgroupmessageinfohandler.Handler,
	sdrb *syncdevicerequestbootstraphandler.Handler,
	sdba *syncdevicebootstrapacceptedhandler.Handler,
	sdbb *syncdevicebootstrapbatchhandler.Handler,
	sdbsi *syncdevicebootstrapsessioninfohandler.Handler,
	sdbgc *syncdevicebootstrapgetconversionshandler.Handler,
	sdbc *syncdevicebootstrapcompletedhandler.Handler,
	// TODO(cleanup): temporary IDENTIFY handler — remove when the
	// identify package is deleted.
	id *identifyhandler.Handler,
	rat *resumeaccesstokenhandler.Handler,
) []socketiohandler.Registrar {
	return []socketiohandler.Registrar{hb, cj, cl, cts, cte, cs, cr, cra, ca, cjw, ccnw, cri, cp, ccon, cspl, cgp, cmt, cst, crc, clv, dms, dmda, dmsa, dmdfm, dmdfe, dmcs, dmdc, edm, pcm, ucm, lck, ulk, pcs, acs, cfs, cls, upu, upc, aps, dsn, gmd, gud, gmfd, gj, gl, ggf, gsm, gsk, psk, rgd, ggd, dgm, hgm, egm, cgm, ggu, lgm, agd, agr, gmi, sdrb, sdba, sdbb, sdbsi, sdbgc, sdbc, id, rat}
}

// provideMaxUnreadGroups maps group_messaging.max_unread_groups onto the
// getgroupunread handler's typed cap. Validate already requires > 0.
func provideMaxUnreadGroups(cfg config.GroupMessagingConfig) getgroupunreadhandler.MaxUnreadGroups {
	return getgroupunreadhandler.MaxUnreadGroups(cfg.MaxUnreadGroups)
}

// provideMaxListPage maps group_messaging.max_list_page onto the
// listgroupmessages handler's typed cap. Validate already requires 1..100.
func provideMaxListPage(cfg config.GroupMessagingConfig) listgroupmessageshandler.MaxListPage {
	return listgroupmessageshandler.MaxListPage(cfg.MaxListPage)
}

// provideBootstrapScopeLastMessageCount translates the infrastructure-side
// bootstrap config into the handler's typed scope last-message-count
// value. A non-positive configured value is soft-corrected to the 30
// default here (the composition root is the single place that knows
// both shapes) so an invalid knob degrades gracefully rather than
// failing startup.
func provideBootstrapScopeLastMessageCount(cfg config.BootstrapConfig) syncdevicerequestbootstraphandler.ScopeLastMessageCount {
	const defaultLastMessageCount = 30
	if cfg.LastMessageCount <= 0 {
		return syncdevicerequestbootstraphandler.ScopeLastMessageCount(defaultLastMessageCount)
	}
	return syncdevicerequestbootstraphandler.ScopeLastMessageCount(cfg.LastMessageCount)
}

// provideChatsBatchSize translates the infrastructure-side bootstrap
// config into the devicebootstrap service's typed chats-per-batch value.
// A non-positive configured value is soft-corrected to the 5 default
// here (matching the Load-time CHATS_BATCH_SIZE default), mirroring
// provideBootstrapScopeLastMessageCount — so an invalid knob degrades
// gracefully rather than failing startup or dividing by zero downstream.
func providePresenceSubscriber(cache port.Cache, ttl config.RedisTTLConfig) *presencesubscribersvc.Service {
	return presencesubscribersvc.NewServiceWithTTL(cache, ttl.PresenceSubscribers)
}

func provideCallState(cache port.Cache, ttl config.RedisTTLConfig) *callstatesvc.Service {
	return callstatesvc.NewServiceWithTTL(cache, ttl.CallRoom, ttl.CallMembers)
}

func provideDirectMessageID(cache port.Cache, ids directmessage.MessageIDGenerator, ttl config.RedisTTLConfig) *directmessageidsvc.Service {
	return directmessageidsvc.NewService(cache, ids, ttl.DirectMessageID)
}

func provideAdminOnlineDevice(cache port.Cache, ttl config.RedisTTLConfig) *adminonlinedevicesvc.Service {
	return adminonlinedevicesvc.NewServiceWithTTL(cache, ttl.AdminOnlineDevice)
}

func provideDeviceBootstrap(
	cache port.Cache,
	primary adminonlinedevicesvc.AdminOnlineDeviceService,
	idgen devicebootstrapsvc.SessionIDGenerator,
	batchSize devicebootstrapsvc.ChatsBatchSize,
	ttl config.RedisTTLConfig,
) *devicebootstrapsvc.Service {
	return devicebootstrapsvc.NewServiceWithTTL(cache, primary, idgen, batchSize, ttl.BootstrapSession, ttl.BootstrapBatch)
}

func provideChatsBatchSize(cfg config.BootstrapConfig) devicebootstrapsvc.ChatsBatchSize {
	const defaultChatsBatchSize = 5
	if cfg.ChatsBatchSize <= 0 {
		return devicebootstrapsvc.ChatsBatchSize(defaultChatsBatchSize)
	}
	return devicebootstrapsvc.ChatsBatchSize(cfg.ChatsBatchSize)
}

func provideBootstrapEstimatedSecondsPerBatch(cfg config.BootstrapConfig) syncdevicebootstrapacceptedhandler.EstimatedSecondsPerBatch {
	const defaultSecondsPerBatch = 1.2
	if cfg.EstimatedSecondsPerBatch <= 0 {
		return syncdevicebootstrapacceptedhandler.EstimatedSecondsPerBatch(defaultSecondsPerBatch)
	}
	return syncdevicebootstrapacceptedhandler.EstimatedSecondsPerBatch(cfg.EstimatedSecondsPerBatch)
}

func provideBootstrapEstimatedDurationMax(cfg config.BootstrapConfig) syncdevicebootstrapacceptedhandler.EstimatedDurationMax {
	const defaultMax = 10
	if cfg.EstimatedDurationMax <= 0 {
		return syncdevicebootstrapacceptedhandler.EstimatedDurationMax(defaultMax)
	}
	return syncdevicebootstrapacceptedhandler.EstimatedDurationMax(cfg.EstimatedDurationMax)
}

func provideBootstrapTimeout(cfg config.BootstrapConfig) syncdevicerequestbootstraphandler.BootstrapTimeout {
	const defaultTimeoutSeconds = 5
	if cfg.TimeoutSeconds <= 0 {
		return syncdevicerequestbootstraphandler.BootstrapTimeout(defaultTimeoutSeconds)
	}
	return syncdevicerequestbootstraphandler.BootstrapTimeout(cfg.TimeoutSeconds)
}

// provideDeviceHeartbeatSubject maps NATS config onto the heartbeat
// use case's typed subject so the use case stays free of the config
// package.
func provideDeviceHeartbeatSubject(cfg config.NATSConfig) heartbeat.DeviceHeartbeatSubject {
	return heartbeat.DeviceHeartbeatSubject(cfg.DeviceHeartbeatSubject)
}

// provideDeviceOnlineSubject maps NATS config onto the IDENTIFY
// handler's typed device-online subject.
func provideDeviceOnlineSubject(cfg config.NATSConfig) identifyhandler.DeviceOnlineSubject {
	return identifyhandler.DeviceOnlineSubject(cfg.DeviceOnlineSubject)
}

// provideDeviceOfflineSubject maps NATS config onto the disconnect
// use case's typed device-offline subject.
func provideDeviceOfflineSubject(cfg config.NATSConfig) disconnectuc.DeviceOfflineSubject {
	return disconnectuc.DeviceOfflineSubject(cfg.DeviceOfflineSubject)
}

// provideAppStateDeviceOnlineSubject maps NATS config onto the
// app:state use case's typed device-online subject (distinct type
// from IDENTIFY's so Wire can inject both).
func provideAppStateDeviceOnlineSubject(cfg config.NATSConfig) appstateuc.DeviceOnlineSubject {
	return appstateuc.DeviceOnlineSubject(cfg.DeviceOnlineSubject)
}

// provideAppStateDeviceOfflineSubject maps NATS config onto the
// app:state use case's typed device-offline subject (distinct type
// from disconnect's so Wire can inject both).
func provideAppStateDeviceOfflineSubject(cfg config.NATSConfig) appstateuc.DeviceOfflineSubject {
	return appstateuc.DeviceOfflineSubject(cfg.DeviceOfflineSubject)
}

// provideIdentifyAckConfig translates the infrastructure-side identify
// config into the IDENTIFY handler's AckConfig value (the composition
// root is the single place that knows both shapes, keeping the handler
// free of the config package).
//
// HeartbeatIntervalMs is soft-corrected to the 30000ms default on a
// non-positive value (a zero heartbeat would be nonsensical). The
// reconnect-policy fields are passed through verbatim — in particular
// MaxAttempts == 0 is a valid "unlimited" value, NOT an error — with
// their .env defaults already applied by Load's SetDefaults.
func provideIdentifyAckConfig(cfg config.IdentifyConfig) identifyhandler.AckConfig {
	const defaultHeartbeatIntervalMs = 30000
	heartbeat := cfg.HeartbeatIntervalMs
	if heartbeat <= 0 {
		heartbeat = defaultHeartbeatIntervalMs
	}
	const defaultContactsMaxPhoneNumbers = 300
	maxPhones := cfg.ContactsMaxPhoneNumbers
	if maxPhones <= 0 {
		maxPhones = defaultContactsMaxPhoneNumbers
	}
	const defaultDirectMessageEditWindowMinutes = 30
	editWindow := cfg.DirectMessageEditWindowMinutes
	if editWindow <= 0 {
		editWindow = defaultDirectMessageEditWindowMinutes
	}
	const defaultGroupMessageInfoWindowDays = 7
	infoWindowDays := cfg.GroupMessageInfoWindowDays
	if infoWindowDays <= 0 {
		infoWindowDays = defaultGroupMessageInfoWindowDays
	}
	const defaultFileRetentionDays = 60
	fileRetentionDays := cfg.FileRetentionDays
	if fileRetentionDays <= 0 {
		fileRetentionDays = defaultFileRetentionDays
	}
	const defaultCallIncomingMissedAfterSeconds = 120
	callMissedAfter := cfg.CallIncomingMissedAfterSeconds
	if callMissedAfter <= 0 {
		callMissedAfter = defaultCallIncomingMissedAfterSeconds
	}
	return identifyhandler.AckConfig{
		HeartbeatIntervalMs:     heartbeat,
		InitialDelayMs:          cfg.InitialDelayMs,
		MaxDelayMs:              cfg.MaxDelayMs,
		BackoffMultiplier:       cfg.BackoffMultiplier,
		JitterPercentage:        cfg.JitterPercentage,
		MaxAttempts:             cfg.MaxAttempts,
		ContactsMaxPhoneNumbers: maxPhones,

		DirectMessageEditWindowMinutes: editWindow,
		GroupMessageInfoWindowDays:     infoWindowDays,
		FileRetentionDays:              fileRetentionDays,

		CallIncomingMissedAfterSeconds: callMissedAfter,
	}
}

// provideRateLimitRegistry maps EVERY inbound (client→server) event onto a
// category rule, with per-event cost overrides for disproportionately
// expensive operations. Category capacities/refills come from config
// (env); the event→category mapping and cost overrides live here so
// registry keys reference the shared event.* constants and can never drift
// from the .On(...) registrations. Unlisted (non-inbound / unknown) events
// fall to the default rule (pass-through when DefaultCapacity is 0).
// Startup fails if any registered handler's event has no explicit rule,
// so a new handler cannot silently run unlimited.
func provideRateLimitRegistry(cfg config.RateLimitConfig, registrars []socketiohandler.Registrar) (ratelimitdomain.Registry, error) {
	ipm := cfg.IPMultiplier
	rule := func(capacity, refill float64, cost int) ratelimitdomain.Rule {
		return ratelimitdomain.Rule{Capacity: capacity, RefillPerSec: refill, Cost: cost, IPMultiplier: ipm}
	}
	withCost := func(r ratelimitdomain.Rule, cost int) ratelimitdomain.Rule {
		r.Cost = cost
		return r
	}

	send := rule(cfg.SendCapacity, cfg.SendRefillPerSec, 1)
	mutate := rule(cfg.MutateCapacity, cfg.MutateRefillPerSec, 1)
	signal := rule(cfg.SignalCapacity, cfg.SignalRefillPerSec, 1)
	read := rule(cfg.ReadCapacity, cfg.ReadRefillPerSec, 2)
	room := rule(cfg.RoomCapacity, cfg.RoomRefillPerSec, 1)
	auth := rule(cfg.AuthCapacity, cfg.AuthRefillPerSec, 1)
	bootstrap := rule(cfg.BootstrapCapacity, cfg.BootstrapRefillPerSec, 1)
	bootstrapXfer := rule(cfg.BootstrapTransferCapacity, cfg.BootstrapTransferRefillPerSec, 1)
	callInit := rule(cfg.CallInitCapacity, cfg.CallInitRefillPerSec, 2)
	callSignal := rule(cfg.CallSignalCapacity, cfg.CallSignalRefillPerSec, 1)

	rules := map[string]ratelimitdomain.Rule{
		// Message write / mutate.
		event.DirectMessageSend:                  send,
		event.SendGroupMessage:                   send,
		event.PutSenderKeys:                      send,
		event.EditGroupMessage:                   send,
		event.EditDirectMessage:                  mutate,
		event.DirectMessageDeleteForMeSync:       mutate,
		event.DirectMessageDeleteForEveryoneSync: mutate,
		event.DirectMessageClearSync:             withCost(mutate, 2), // bulk delete
		event.DirectMessageDeleteChatSync:        withCost(mutate, 2), // bulk delete
		event.PinChatMessage:                     mutate,
		event.UnpinChatMessage:                   mutate,
		event.LockChat:                           mutate,
		event.UnlockChat:                         mutate,
		event.PinChatSync:                        mutate,
		event.ArchiveChatSync:                    mutate,
		event.ChatFolderSync:                     mutate,
		event.ChatLockState:                      mutate,
		event.RegisterGroupDevice:                mutate,
		event.DeleteGroupMessage:                 mutate,
		event.HideGroupMessages:                  mutate,
		event.ClearGroupMessages:                 mutate,
		event.GroupMessageDelivered:              signal,
		event.GroupMessageRead:                   signal,

		// High-frequency signals (receipts / typing / presence / heartbeat).
		event.DirectMessageDeliveredAck: signal,
		event.DirectMessageSeenAck:      signal,
		event.ChatTypingStart:           signal,
		event.ChatTypingEnd:             signal,
		event.UserPresenceUpdate:        signal,
		event.UserPresenceContacts:      read, // batch ResolveMany — treated as an expensive read
		event.Heartbeat:                 signal,
		event.AppState:                  signal, // publishes to NATS on every event
		// Expensive reads (cache + gRPC).
		event.GetMyDevices:      read,
		event.GetUserDevices:    read,
		event.GetMyFullDevices:  read,
		event.GetGroupFence:     read,
		event.GetSenderKeys:     read,
		event.GetGroupDevices:   read,
		event.GetGroupUnread:    withCost(read, 3), // batch of up to 30 groups; heaviest read
		event.ListGroupMessages: read,
		event.GroupMessageInfo:  read,
		event.DeviceSyncNext:    withCost(room, 2), // paging read; room cadence + cost 2

		// Room / lifecycle.
		event.ChatJoin:                room,
		event.ChatLeave:               room,
		event.GroupJoin:               room,              // open-group presence subscribe
		event.GroupLeave:              room,              // close-group presence unsubscribe
		identifyhandler.EventIdentify: withCost(room, 2), // connect handshake; gRPC + sync

		// Auth-sensitive (in-band refresh — headroom so no refresh loop).
		event.AccessTokenResume: auth,

		// Device bootstrap / sync.
		event.SyncDeviceRequestBootstrap:        withCost(bootstrap, 2),
		event.SyncDeviceBootstrapAccepted:       bootstrap,
		event.SyncDeviceBootstrapSessionInfo:    bootstrapXfer,
		event.SyncDeviceBootstrapGetConversions: bootstrapXfer,
		event.SyncDeviceBootstrapCompleted:      bootstrap,
		event.SyncDeviceBootstrapBatch:          bootstrapXfer,

		// Call / WebRTC signaling.
		event.CallStart:              callInit,
		event.CallRejected:           room,
		event.CallRingingAccepted:    room,
		event.CallAccept:             room,
		event.CallJoinWithWebRTC:     room,
		event.CallLeaved:             room,
		event.CallConnectWebRtc:      room,
		event.CallRestartIce:         callSignal,
		event.CallMuteToggle:         callSignal,
		event.CallProduce:            callSignal,
		event.CallConsume:            callSignal,
		event.CallSetPreferredLayers: callSignal,
		event.CallGetProducers:       callSignal,
		event.CallStatus:             callSignal,
		event.CallReconnected:        callSignal,
	}

	if err := checkRateLimitCoverage(rules, registrars); err != nil {
		return nil, err
	}

	defaultRule := rule(cfg.DefaultCapacity, cfg.DefaultRefillPerSec, 1)
	return ratelimitdomain.NewMapRegistry(rules, defaultRule), nil
}

func checkRateLimitCoverage(rules map[string]ratelimitdomain.Rule, registrars []socketiohandler.Registrar) error {
	var missing []string
	for _, r := range registrars {
		if _, ok := rules[r.Event()]; !ok {
			missing = append(missing, r.Event())
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("rate limit registry: no rule for inbound events %v", missing)
	}
	return nil
}

// socketLaneTable assigns every inbound event to the per-socket lane whose
// FIFO order it needs. Unlisted events run on lanes.Default.
func socketLaneTable() lanes.Table {
	return lanes.Table{
		// Presence / liveness: the last state sent must win.
		event.Heartbeat:          lanes.Presence,
		event.AppState:           lanes.Presence,
		event.UserPresenceUpdate: lanes.Presence,
		event.ChatTypingStart:    lanes.Presence,
		event.ChatTypingEnd:      lanes.Presence,

		// Chat: send / edit / rooms — message path stays ordered and
		// independent of deletes and pin/archive syncs.
		event.DirectMessageSend: lanes.Chat,
		event.EditDirectMessage: lanes.Chat,
		event.ChatJoin:          lanes.Chat,
		event.ChatLeave:         lanes.Chat,

		// Group: group-messaging (GMS) — own FIFO so a slow fence/send
		// cannot stall direct-chat, and group events stay ordered
		// (send cannot overtake fence on the same socket).
		event.GroupJoin:           lanes.Group,
		event.GroupLeave:          lanes.Group,
		event.GetGroupFence:       lanes.Group,
		event.SendGroupMessage:    lanes.Group,
		event.GetSenderKeys:       lanes.Group,
		event.PutSenderKeys:       lanes.Group,
		event.RegisterGroupDevice: lanes.Group,
		event.GetGroupDevices:     lanes.Group,
		event.DeleteGroupMessage:  lanes.Group,
		event.HideGroupMessages:   lanes.Group,
		event.EditGroupMessage:    lanes.Group,
		event.ClearGroupMessages:  lanes.Group,
		event.GetGroupUnread:           lanes.Group,
		event.ListGroupMessages:        lanes.Group,
		event.GroupMessageDelivered: lanes.Group,
		event.GroupMessageRead:      lanes.Group,
		event.GroupMessageInfo:      lanes.Group,

		// ChatDelete: clear + delete-* syncs.
		event.DirectMessageDeleteForMeSync:       lanes.ChatDelete,
		event.DirectMessageDeleteForEveryoneSync: lanes.ChatDelete,
		event.DirectMessageClearSync:             lanes.ChatDelete,
		event.DirectMessageDeleteChatSync:        lanes.ChatDelete,

		// ChatPin: pin/unpin message + pin-chat / archive-chat sync.
		event.PinChatMessage:   lanes.ChatPin,
		event.UnpinChatMessage: lanes.ChatPin,
		event.LockChat:         lanes.ChatPin,
		event.UnlockChat:       lanes.ChatPin,
		event.PinChatSync:      lanes.ChatPin,
		event.ArchiveChatSync:  lanes.ChatPin,
		event.ChatFolderSync:   lanes.ChatPin,
		event.ChatLockState:    lanes.ChatPin,

		// Direct-chat receipts: delivered and seen share one lane so their
		// relative order is kept, apart from sends and edits.
		event.DirectMessageDeliveredAck: lanes.Receipt,
		event.DirectMessageSeenAck:      lanes.Receipt,

		// Call / WebRTC signaling.
		event.CallStart:              lanes.Call,
		event.CallRejected:           lanes.Call,
		event.CallRingingAccepted:    lanes.Call,
		event.CallAccept:             lanes.Call,
		event.CallJoinWithWebRTC:     lanes.Call,
		event.CallConnectWebRtc:      lanes.Call,
		event.CallRestartIce:         lanes.Call,
		event.CallProduce:            lanes.Call,
		event.CallConsume:            lanes.Call,
		event.CallSetPreferredLayers: lanes.Call,
		event.CallGetProducers:       lanes.Call,
		event.CallMuteToggle:         lanes.Call,
		event.CallStatus:             lanes.Call,
		event.CallReconnected:        lanes.Call,
		event.CallLeaved:             lanes.Call,

		// Session / devices / reads / bootstrap.
		identifyhandler.EventIdentify:           lanes.Default,
		event.AccessTokenResume:                 lanes.Default,
		event.DeviceSyncNext:                    lanes.Default,
		event.GetMyDevices:                      lanes.Default,
		event.GetMyFullDevices:                  lanes.Default,
		event.GetUserDevices:                    lanes.Default,
		event.UserPresenceContacts:              lanes.Default,
		event.SyncDeviceRequestBootstrap:        lanes.Default,
		event.SyncDeviceBootstrapAccepted:       lanes.Default,
		event.SyncDeviceBootstrapBatch:          lanes.Default,
		event.SyncDeviceBootstrapSessionInfo:    lanes.Default,
		event.SyncDeviceBootstrapGetConversions: lanes.Default,
		event.SyncDeviceBootstrapCompleted:      lanes.Default,
	}
}

// provideSocketLanes builds the ordered per-socket lane configuration, or
// returns nil when lanes are disabled (original unordered dispatch).
// Startup fails if a registered handler's event has no explicit lane, so a
// new handler is placed deliberately. A lane smaller than the rate-limit
// burst of one of its events is logged: such a burst overflows the lane
// (overloaded ACK) before the limiter would reject it.
func provideSocketLanes(cfg config.SocketIOConfig, rl ratelimitdomain.Registry, registrars []socketiohandler.Registrar) (*socketiohandler.Lanes, error) {
	lc := cfg.Lanes
	if !lc.Enabled {
		return nil, nil
	}
	table := socketLaneTable()
	var missing []string
	for _, r := range registrars {
		if _, ok := table[r.Event()]; !ok {
			missing = append(missing, r.Event())
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("socket lanes: no lane for inbound events %v", missing)
	}

	action, ok := lanes.ParseAbandonLimitAction(lc.OnAbandonLimit)
	if !ok {
		return nil, fmt.Errorf("socket lanes: unknown on_abandon_limit %q (want reject or close)", lc.OnAbandonLimit)
	}
	lanesCfg := lanes.Config{
		QueueCapacity:           lc.QueueCapacity,
		EventTimeout:            lc.EventTimeout,
		OverflowDisconnectAfter: lc.OverflowDisconnectAfter,
		AbandonLimitAction:      action,
		MaxPauseMultiplier:      lc.MaxPauseMultiplier,
	}
	if len(lc.QueueCapacityOverrides) > 0 {
		lanesCfg.CapacityOverrides = make(map[lanes.Lane]int, len(lc.QueueCapacityOverrides))
		for name, n := range lc.QueueCapacityOverrides {
			l, ok := lanes.ParseLane(name)
			if !ok {
				return nil, fmt.Errorf("socket lanes: unknown lane %q in queue capacity overrides", name)
			}
			lanesCfg.CapacityOverrides[l] = n
		}
	}

	if rl != nil {
		for ev, l := range table {
			rule, ok := rl.RuleFor(ev)
			if !ok || rule.Cost <= 0 {
				continue
			}
			burst := int(rule.Capacity) / rule.Cost
			if c := lanesCfg.CapacityFor(l); burst > c {
				slog.Warn("socket lane smaller than rate-limit burst",
					slog.String("event", ev),
					slog.String("lane", l.String()),
					slog.Int("lane_capacity", c),
					slog.Int("rate_limit_burst", burst),
					logkit.Component("socketio"),
				)
			}
		}
	}

	return &socketiohandler.Lanes{
		Table:   table,
		Config:  lanesCfg,
		Metrics: lanes.NewOTelMetrics(),
	}, nil
}

// provideWireTransformerRegistry constructs the Phase 3 replay
// registry by aggregating each per-event wire.go module's
// WireMappings() output. Single central composition site — keeps
// per-event modules from depending on the registry singleton (no
// global state, no init() side effects), while still letting
// replay look up "given this event_type, here's the decoder +
// transformer pair to apply".
//
// Adding a new event-type to the substrate: implement
// WireMappings() on the new event's wire.go, append a call below.
// Wire's static analysis catches duplicate registrations via the
// Register's error return (the provider surfaces it as a fail-
// fast panic at startup).
func provideWireTransformerRegistry() (*wireregistrysvc.Registry, error) {
	r := wireregistrysvc.New()
	all := [][]wireregistrysvc.Mapping{
		directmessagedeliverysvc.WireMappings(),
		directmessagesendersyncsvc.WireMappings(),
		editdirectmessagedeliverysvc.WireMappings(),
		editdirectmessagesendersyncsvc.WireMappings(),
		directmessageclearsyncsvc.WireMappings(),
		directmessagedeletechatsyncsvc.WireMappings(),
		directmessagedeleteforeveryonesyncsvc.WireMappings(),
		directmessagedeleteformesyncsvc.WireMappings(),
		pinchatsyncsvc.WireMappings(),
		archivechatsyncsvc.WireMappings(),
		chatfoldersyncsvc.WireMappings(),
		chatlockstatesyncsvc.WireMappings(),
		sessionlogoutsvc.WireMappings(),
		usersynccontactssvc.WireMappings(),
		groupmessagereceiptsvc.WireMappings(),
		callincomingpersistsvc.WireMappings(),
	}
	for _, mappings := range all {
		if err := r.RegisterAll(mappings); err != nil {
			return nil, fmt.Errorf("wire transformer registry: %w", err)
		}
	}
	return r, nil
}

// provideTopicHandlers collects every Kafka topic handler so the
// ConsumerRunner can wire them in one pass. Adding a new Kafka
// consumer = add a parameter and append it to the slice; nothing
// else in the framework changes.
func provideTopicHandlers(
	uc *usercontactsupdatedhandler.Handler,
	ub *userblockingeventshandler.Handler,
	uas *useraccountsettingshandler.Handler,
	kbol *keybundleopklowhandler.Handler,
	udc *userdeviceschangedhandler.Handler,
	uslr *usersessionslogoutrequestedhandler.Handler,
	uae *userautheventshandler.Handler,
	sn *sendnotificationconsumer.Consumer,
	uppe *userprofilepictureeventshandler.Handler,
	ge *groupeventhandler.Handler,
	grs *groupreceiptstatushandler.Handler,
) []port.TopicHandler {
	return []port.TopicHandler{uc, ub, uas, kbol, udc, uslr, uae, sn, uppe, ge, grs}
}

// provideSubjectHandlers collects every NATS subject handler so the
// NATS ConsumerRunner can wire them in one pass. Adding a new NATS
// consumer = add a parameter and append it to the slice.
func provideSubjectHandlers(
	up *userpresencehandler.Handler,
	me *mediaeventhandler.Handler,
) []port.SubjectHandler {
	return []port.SubjectHandler{up, me}
}

// provideUserPresenceSubject maps NATS config onto the user-presence
// handler's typed subject so the package never imports config.
func provideUserPresenceSubject(cfg config.NATSConfig) userpresencehandler.UserPresenceSubject {
	return userpresencehandler.UserPresenceSubject(cfg.UserPresenceSubject)
}

// provideMediaEventSubject maps NATS config onto the media-event
// handler's typed subject so the package never imports config.
func provideMediaEventSubject(cfg config.NATSConfig) mediaeventhandler.Subject {
	return mediaeventhandler.Subject(cfg.MediaEventSubject)
}

// routingLifecycle is the wire-facing bundle for directed routing
// (Module + Dispatcher facade). Wire allows at most one non-error /
// non-cleanup return value per provider, so the pair is wrapped here.
type routingLifecycle struct {
	Module     *routingmodule.Module
	Dispatcher dispatcher.Dispatcher
}

// provideRoutingLifecycle composes the directed-routing Module (Phase 6
// §5 items 2–3) and the cutover Dispatcher facade. MissReporter publishes
// DeliveryMiss to message.delivery.miss via the sync Kafka publisher
// (LogReporter remains the nil-publisher / publish-failure fallback).
// Transport uses a dedicated pub/sub client with explicit timeouts
// (review-round-2 §5). Cleanup closes the transport (+ lease deregister).
func provideRoutingLifecycle(
	ctx context.Context,
	cache port.Cache,
	io *socket.Server,
	cfg *config.Config,
	ids *uuidinfra.UUIDv7Generator,
	missPublisher port.KafkaPublisher,
) (*routingLifecycle, func(), error) {
	misses := missreporter.New(missPublisher)
	pool := cfg.Redis.PoolSize / 4
	if pool < 4 {
		pool = 4
	}
	opts := pubsub.Options{
		Addr:         cfg.Redis.Addr,
		Password:     cfg.Redis.Password,
		DB:           cfg.Redis.DB,
		PoolSize:     pool,
		MinIdleConns: 1,
		DialTimeout:  5 * time.Second,
		WriteTimeout: 3 * time.Second,
		ReadTimeout:  3 * time.Second,
	}
	mod, cleanup, err := routingmodule.New(ctx, cache, io, cfg.Routing, opts, misses)
	if err != nil {
		return nil, nil, err
	}
	local := localdispatch.New(io)
	disp := dispatcher.NewWithSystemClock(mod.Router, local, ids)
	return &routingLifecycle{Module: mod, Dispatcher: disp}, cleanup, nil
}

func provideRoutingModule(r *routingLifecycle) *routingmodule.Module { return r.Module }

func provideRoutingDispatcher(r *routingLifecycle) dispatcher.Dispatcher { return r.Dispatcher }

// provideRoutingHeartbeat / provideRoutingDeregister expose Module fields
// so wire can inject lifecycle handlers without depending on *Module.
func provideRoutingHeartbeat(m *routingmodule.Module) routingport.HeartbeatManager {
	return m.Heartbeat
}

func provideRoutingDeregister(m *routingmodule.Module) disconnectuc.SessionDeregistrar {
	return m.Deregister
}

// provideNotificationBuffer constructs the send-notification batch
// buffer and starts its owner goroutine. Stop is invoked from
// app.shutdown after the async runner drains.
func provideNotificationBuffer(
	producer *kafkainfra.SyncProducer,
	cfg config.NotificationBufferConfig,
) *kafkainfra.NotificationBuffer {
	b := kafkainfra.NewNotificationBuffer(producer, cfg)
	b.Start()
	return b
}
