//go:build wireinject

package main

import (
	"context"

	"github.com/google/wire"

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
	usersessionslogoutrequestedhandler "socket-gateway-service/internal/application/messaging/usersessionslogoutrequested"
	"socket-gateway-service/internal/application/port"
	accountsvc "socket-gateway-service/internal/application/service/account"
	adminonlinedevicesvc "socket-gateway-service/internal/application/service/adminonlinedevice"
	callendednotificationsvc "socket-gateway-service/internal/application/service/callendednotification"
	callincomingnotificationsvc "socket-gateway-service/internal/application/service/callincomingnotification"
	callincomingpersistsvc "socket-gateway-service/internal/application/service/callincomingpersist"
	callpeerconnectionqualitysvc "socket-gateway-service/internal/application/service/callpeerconnectionquality"
	callpermissionsvc "socket-gateway-service/internal/application/service/callpermission"
	callstatesvc "socket-gateway-service/internal/application/service/callstate"
	chatfoldersyncsvc "socket-gateway-service/internal/application/service/chatfoldersync"
	chatfoldersyncpersistsvc "socket-gateway-service/internal/application/service/chatfoldersyncpersist"
	chatlockstatesyncsvc "socket-gateway-service/internal/application/service/chatlockstatesync"
	chatlockstatesyncpersistsvc "socket-gateway-service/internal/application/service/chatlockstatesyncpersist"
	chatstateacksvc "socket-gateway-service/internal/application/service/chatstateack"
	chatstatepublishersvc "socket-gateway-service/internal/application/service/chatstatepublisher"
	devicebootstrapsvc "socket-gateway-service/internal/application/service/devicebootstrap"
	devicelastactivitysvc "socket-gateway-service/internal/application/service/devicelastactivity"
	devicereplaysvc "socket-gateway-service/internal/application/service/devicereplay"
	devicesyncsvc "socket-gateway-service/internal/application/service/devicesync"
	directmessageclearpersistsvc "socket-gateway-service/internal/application/service/directmessageclearpersist"
	directmessageclearsyncsvc "socket-gateway-service/internal/application/service/directmessageclearsync"
	directmessagedeletechatpersistsvc "socket-gateway-service/internal/application/service/directmessagedeletechatpersist"
	directmessagedeletechatsyncsvc "socket-gateway-service/internal/application/service/directmessagedeletechatsync"
	directmessagedeleteforeveryonepersistsvc "socket-gateway-service/internal/application/service/directmessagedeleteforeveryonepersist"
	directmessagedeleteforeveryonesyncsvc "socket-gateway-service/internal/application/service/directmessagedeleteforeveryonesync"
	directmessagedeleteformepersistsvc "socket-gateway-service/internal/application/service/directmessagedeleteformepersist"
	directmessagedeleteformesyncsvc "socket-gateway-service/internal/application/service/directmessagedeleteformesync"
	directmessagedeliverysvc "socket-gateway-service/internal/application/service/directmessagedelivery"
	directmessageidsvc "socket-gateway-service/internal/application/service/directmessageid"
	directmessagenotificationsvc "socket-gateway-service/internal/application/service/directmessagenotification"
	directmessageresponsesvc "socket-gateway-service/internal/application/service/directmessageresponse"
	directmessagesendersyncsvc "socket-gateway-service/internal/application/service/directmessagesendersync"
	directmessagesendpersistsvc "socket-gateway-service/internal/application/service/directmessagesendpersist"
	directmessagevalidatorsvc "socket-gateway-service/internal/application/service/directmessagevalidator"
	editdirectmessagedeliverysvc "socket-gateway-service/internal/application/service/editdirectmessagedelivery"
	editdirectmessagepersistsvc "socket-gateway-service/internal/application/service/editdirectmessagepersist"
	editdirectmessagesendersyncsvc "socket-gateway-service/internal/application/service/editdirectmessagesendersync"
	eventdispatchersvc "socket-gateway-service/internal/application/service/eventdispatcher"
	groupinfosvc "socket-gateway-service/internal/application/service/groupinfo"
	groupmessagereceiptsvc "socket-gateway-service/internal/application/service/groupmessagereceipt"
	groupstatechangedsvc "socket-gateway-service/internal/application/service/groupstatechanged"
	notificationdispatchersvc "socket-gateway-service/internal/application/service/notificationdispatcher"
	notificationhandlersvc "socket-gateway-service/internal/application/service/notificationhandler"
	notificationpublishersvc "socket-gateway-service/internal/application/service/notificationpublisher"
	presenceresolversvc "socket-gateway-service/internal/application/service/presenceresolver"
	presencesubscribersvc "socket-gateway-service/internal/application/service/presencesubscriber"
	privacypolicysvc "socket-gateway-service/internal/application/service/privacypolicy"
	sessionlogoutsvc "socket-gateway-service/internal/application/service/sessionlogout"
	socketerrorsvc "socket-gateway-service/internal/application/service/socketerror"
	userblocksvc "socket-gateway-service/internal/application/service/userblock"
	usercachebootstrapsvc "socket-gateway-service/internal/application/service/usercachebootstrap"
	usercontactsvc "socket-gateway-service/internal/application/service/usercontact"
	userdevicequerysvc "socket-gateway-service/internal/application/service/userdevicequery"
	userpresencesvc "socket-gateway-service/internal/application/service/userpresence"
	usersynccontactssvc "socket-gateway-service/internal/application/service/usersynccontacts"
	userupdatedevicessvc "socket-gateway-service/internal/application/service/userupdatedevices"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/internal/domain/chat/directmessage"
	domaincontact "socket-gateway-service/internal/domain/contact"
	domaingroup "socket-gateway-service/internal/domain/group"
	domaingroupmessaging "socket-gateway-service/internal/domain/groupmessaging"
	domainnotification "socket-gateway-service/internal/domain/notification"
	domainsession "socket-gateway-service/internal/domain/session"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	"socket-gateway-service/internal/domain/userdevice"
	pushprovider "socket-gateway-service/internal/infrastructure/notification/push"

	appstateuc "socket-gateway-service/internal/application/usecase/appstate"
	chatjoinuc "socket-gateway-service/internal/application/usecase/chatjoin"
	chatleaveuc "socket-gateway-service/internal/application/usecase/chatleave"
	chattypingenduc "socket-gateway-service/internal/application/usecase/chattypingend"
	chattypingstartuc "socket-gateway-service/internal/application/usecase/chattypingstart"
	cleargroupmessagesuc "socket-gateway-service/internal/application/usecase/cleargroupmessages"
	deletegroupmessageuc "socket-gateway-service/internal/application/usecase/deletegroupmessage"
	disconnectuc "socket-gateway-service/internal/application/usecase/disconnect"
	editgroupmessageuc "socket-gateway-service/internal/application/usecase/editgroupmessage"
	getgroupdevicesuc "socket-gateway-service/internal/application/usecase/getgroupdevices"
	getgroupfenceuc "socket-gateway-service/internal/application/usecase/getgroupfence"
	getgroupmembersonlineuc "socket-gateway-service/internal/application/usecase/getgroupmembersonline"
	getgroupunreaduc "socket-gateway-service/internal/application/usecase/getgroupunread"
	getsenderkeysuc "socket-gateway-service/internal/application/usecase/getsenderkeys"
	groupchatjoinuc "socket-gateway-service/internal/application/usecase/groupchatjoin"
	groupchatleaveuc "socket-gateway-service/internal/application/usecase/groupchatleave"
	"socket-gateway-service/internal/application/usecase/heartbeat"
	ackgroupmessagedelivereduc "socket-gateway-service/internal/application/usecase/ackgroupmessagedelivered"
	ackgroupmessagereaduc "socket-gateway-service/internal/application/usecase/ackgroupmessageread"
	getgroupmessageinfouc "socket-gateway-service/internal/application/usecase/getgroupmessageinfo"
	hidegroupmessageuc "socket-gateway-service/internal/application/usecase/hidegroupmessage"
	listgroupmessagesuc "socket-gateway-service/internal/application/usecase/listgroupmessages"
	markgroupreaduc "socket-gateway-service/internal/application/usecase/markgroupread"
	putsenderkeysuc "socket-gateway-service/internal/application/usecase/putsenderkeys"
	registergroupdeviceuc "socket-gateway-service/internal/application/usecase/registergroupdevice"
	resumeaccesstokenuc "socket-gateway-service/internal/application/usecase/resumeaccesstoken"
	sendgroupmessageuc "socket-gateway-service/internal/application/usecase/sendgroupmessage"
	userpresencecontactsuc "socket-gateway-service/internal/application/usecase/userpresencecontacts"
	userpresenceupdateuc "socket-gateway-service/internal/application/usecase/userpresenceupdate"
	"socket-gateway-service/internal/infrastructure/async"
	cacheredis "socket-gateway-service/internal/infrastructure/cache/redis"
	"socket-gateway-service/internal/infrastructure/config"
	deviceeventstoreclient "socket-gateway-service/internal/infrastructure/grpc/client/device_event_store"
	groupclient "socket-gateway-service/internal/infrastructure/grpc/client/group"
	groupmessagingclient "socket-gateway-service/internal/infrastructure/grpc/client/group_messaging"
	mediaclient "socket-gateway-service/internal/infrastructure/grpc/client/media"
	messagestateclient "socket-gateway-service/internal/infrastructure/grpc/client/message_state"
	useraccountclient "socket-gateway-service/internal/infrastructure/grpc/client/user_account"
	userdevicecacheclient "socket-gateway-service/internal/infrastructure/grpc/client/user_device_cache"
	userpresenceclient "socket-gateway-service/internal/infrastructure/grpc/client/user_presence"
	"socket-gateway-service/internal/infrastructure/grpc/manager"
	"socket-gateway-service/internal/infrastructure/grpc/resilience"
	jwtinfra "socket-gateway-service/internal/infrastructure/jwt"
	"socket-gateway-service/internal/infrastructure/messaging/kafka"
	natsinfra "socket-gateway-service/internal/infrastructure/messaging/nats"
	"socket-gateway-service/internal/infrastructure/socketio"
	"socket-gateway-service/internal/infrastructure/socketio/deferrednoop"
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
	markgroupreadhandler "socket-gateway-service/internal/interfaces/socketio/handler/groupchat/markgroupread"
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
	// TODO(cleanup): temporary IDENTIFY handler — remove with the identify package.
	identifyhandler "socket-gateway-service/internal/interfaces/socketio/identify"
)

// configSet provides the root Config and pulls each sub-config out so
// individual adapters depend on just what they need (DIP).
var configSet = wire.NewSet(
	config.AppCfg,
	config.RedisCfg,
	config.KafkaCfg,
	config.NatsCfg,
	config.SocketIOCfg,
	config.GRPCCfg,
	config.AsyncRunnerCfg,
	config.NotificationBufferCfg,
	config.GroupMessagingCfg,
	config.BootstrapCfg,
	config.IdentifyCfg,
	config.AuthCfg,
	config.JWTCfg,
	config.RateLimitCfg,
	config.RedisTTLCfg,
)

// NOTE: the per-event rate limiter's component graph (Redis L2 store,
// L1 lease cache, tiered limiter, application service, metrics) is
// HAND-WIRED in wire_gen.go rather than expressed as a wire provider set.
// Its constructors take bare primitives (durations, bool, sample counts)
// pulled from RateLimitConfig, which wire cannot supply without a swarm of
// trivial per-field providers; hand-wiring it beside the other config-
// driven components (identify ack, auth) is the established pattern here.
// See initializeApp in wire_gen.go and provideRateLimitRegistry in
// providers.go. provideSocketLanes (app.SocketLanes) is hand-wired the
// same way, right after the rate limiter whose registry it reads.

// infraSet wires the Phase 1 adapters and binds them to their ports.
var infraSet = wire.NewSet(
	cacheredis.New,
	wire.Bind(new(port.Cache), new(*cacheredis.Client)),

	kafka.NewProducer,
	wire.Bind(new(port.EventPublisher), new(*kafka.Producer)),

	kafka.NewConsumer,
	wire.Bind(new(port.EventConsumer), new(*kafka.Consumer)),

	kafka.NewSyncProducer,
	wire.Bind(new(port.KafkaPublisher), new(*kafka.SyncProducer)),
	wire.Bind(new(port.KafkaBatchPublisher), new(*kafka.SyncProducer)),

	provideNotificationBuffer,
	wire.Bind(new(domainnotification.NotificationBuffer), new(*kafka.NotificationBuffer)),

	natsinfra.New,
	wire.Bind(new(port.Publisher), new(*natsinfra.Client)),
)

// gatewaySet wires the Phase 4 Socket.IO server (in-memory adapter —
// cross-node fan-out is directed routing, not the Redis Socket.IO adapter).
var gatewaySet = wire.NewSet(
	provideNilSocketIOAdapter,
	socketio.NewServer,
	provideSocketIOServer,
)

// routingSet composes the directed-routing Module + Dispatcher facade
// (handoff §2 option 2). Field extractors feed Heartbeat / Deregister
// into lifecycle handlers. deferrednoop stubs bind port.Emitter /
// RoomJoiner only for the three TODO(routing) call-media consumers
// (callproduce / callleaved). userpresence uses Dispatcher.
var routingSet = wire.NewSet(
	provideRoutingLifecycle,
	provideRoutingModule,
	provideRoutingDispatcher,
	provideRoutingHeartbeat,
	provideRoutingDeregister,
	deferrednoop.NewDeferredNoopEmitter,
	wire.Bind(new(port.Emitter), new(*deferrednoop.DeferredNoopEmitter)),
	deferrednoop.NewDeferredNoopRoomJoiner,
	wire.Bind(new(port.RoomJoiner), new(*deferrednoop.DeferredNoopRoomJoiner)),
)

// handlersSet wires every per-event handler and aggregates them into a
// []Registrar that main installs after Wire builds the graph. Adding a
// new event = one use case constructor + one handler constructor +
// extending provideRegistrars to include it.
var handlersSet = wire.NewSet(
	provideDeviceHeartbeatSubject,
	heartbeat.NewUseCase,
	socketiohandler.NewHeartbeatHandler,

	chatjoinuc.NewService,
	wire.Bind(new(chatjoinuc.UseCase), new(*chatjoinuc.Service)),
	chatjoinhandler.NewHandler,

	chatleaveuc.NewService,
	wire.Bind(new(chatleaveuc.UseCase), new(*chatleaveuc.Service)),
	chatleavehandler.NewHandler,

	chattypingstartuc.NewService,
	wire.Bind(new(chattypingstartuc.UseCase), new(*chattypingstartuc.Service)),
	chattypingstarthandler.NewHandler,

	chattypingenduc.NewService,
	wire.Bind(new(chattypingenduc.UseCase), new(*chattypingenduc.Service)),
	chattypingendhandler.NewHandler,

	directmessagevalidatorsvc.NewService,
	wire.Bind(new(directmessage.DirectMessageSendValidator), new(*directmessagevalidatorsvc.Service)),

	uuidinfra.NewV7Generator,
	wire.Bind(new(directmessage.MessageIDGenerator), new(*uuidinfra.UUIDv7Generator)),
	// Same UUIDv7 generator backs the bootstrap session id (server-owned).
	wire.Bind(new(devicebootstrapsvc.SessionIDGenerator), new(*uuidinfra.UUIDv7Generator)),

	directmessageresponsesvc.NewService,
	wire.Bind(new(directmessage.DirectMessageSendResponseBuilder), new(*directmessageresponsesvc.Service)),

	provideDirectMessageID,
	wire.Bind(new(directmessageidsvc.Assigner), new(*directmessageidsvc.Service)),

	socketerrorsvc.NewService,
	wire.Bind(new(domainsocketio.SocketErrorResponder), new(*socketerrorsvc.Service)),

	// DIRECT_MESSAGE_SEND persists through DeviceEventStore AppendBatch
	// (directmessagesendpersist) and emits with the store-assigned seqs
	// via the two emitters below — no Redis INCR / Kafka on this path.
	directmessagedeliverysvc.NewService,
	directmessagesendersyncsvc.NewService,
	directmessagesendpersistsvc.NewService,

	// MessageNotificationProcessor — triggers a chat:direct:new push
	// notification in DIRECT_MESSAGE_SEND's post-ack fanout when
	// the receiver is NOT active in the chat and has not turned push
	// notifications off (UserAccountService). First business
	// consumer of the notification-publisher infrastructure built
	// in the prior phase.
	directmessagenotificationsvc.NewService,
	wire.Bind(new(directmessage.MessageNotificationProcessor), new(*directmessagenotificationsvc.Service)),

	directmessagesendhandler.NewHandler,

	chatstatepublishersvc.NewService,
	wire.Bind(new(port.ChatStatePublisher), new(*chatstatepublishersvc.Service)),

	chatstateacksvc.NewService,
	wire.Bind(new(chatstateacksvc.Recorder), new(*chatstateacksvc.Service)),

	directmessagedeliveredackhandler.NewHandler,

	directmessageseenackhandler.NewHandler,
	wire.Bind(new(directmessageseenackhandler.ReadReceiptsPrivacy), new(*accountsvc.Service)),

	// DIRECT_MESSAGE_DELETE_FOR_ME_SYNC persists through
	// DeviceEventStore AppendBatch (directmessagedeleteformepersist, no
	// idempotency keys) and emits with the store-assigned seqs — no
	// Redis INCR / Kafka on this path.
	directmessagedeleteformesyncsvc.NewService,
	directmessagedeleteformepersistsvc.NewService,

	directmessagedeleteformesynchandler.NewHandler,

	// DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC persists through
	// DeviceEventStore AppendBatch (directmessagedeleteforeveryonepersist,
	// no idempotency keys) and emits with the store-assigned seqs — no
	// Redis INCR / Kafka on this path.
	directmessagedeleteforeveryonesyncsvc.NewService,
	directmessagedeleteforeveryonepersistsvc.NewService,

	directmessagedeleteforeveryonesynchandler.NewHandler,

	// DIRECT_MESSAGE_CLEAR_SYNC persists through DeviceEventStore
	// AppendBatch (directmessageclearpersist, store event_type
	// DIRECT_MESSAGE_CLEARED, no idempotency keys) and emits with the
	// store-assigned seqs — no Redis INCR / Kafka on this path.
	directmessageclearsyncsvc.NewService,
	directmessageclearpersistsvc.NewService,

	directmessageclearsynchandler.NewHandler,

	// directchat:pin:message — pins one message in a direct chat via
	// ChatStateClient.PinChatMessage, ACKs the originator, then
	// RouteToUsers both participants with {chatId, messageId, deviceId}.
	// No DeviceEventStore; offline clients recover from IDENTIFY
	// chatStates.pinnedMsgIds.
	pinchatmessagehandler.NewHandler,

	// directchat:unpin:message — structural twin of pin:message.
	unpinchatmessagehandler.NewHandler,

	// chat:lock — LockChat on message-state, then RouteToUser
	// chat:lock:ack {chatId, deviceId} to the user's own
	// sessions. Offline clients recover from IDENTIFY chatStates.locked.
	lockchathandler.NewHandler,

	// chat:unlock — structural twin of chat:lock (UnlockChat RPC).
	unlockchathandler.NewHandler,

	// PIN_CHAT_SYNC — SetChatPinned then RouteToUser
	// {chatId, pinned, deviceId}. Replay-only WireMappings remain
	// for historical ciphertext rows.
	pinchatsynchandler.NewHandler,

	// ARCHIVE_CHAT_SYNC — SetChatArchived then RouteToUser
	// {chatId, archived, deviceId}. Replay-only WireMappings remain
	// for historical ciphertext rows.
	archivechatsynchandler.NewHandler,

	// chat:folder:sync — structural twin of ARCHIVE_CHAT_SYNC.
	// Encrypted chat-folder snapshot to companion devices.
	chatfoldersyncsvc.NewService,
	chatfoldersyncpersistsvc.NewService,

	chatfoldersynchandler.NewHandler,

	// chat:lock:state — twin of chat:folder:sync (mobile-only).
	// Persist as chat:lock:state:sync; ack chat:lock:state:ack.
	chatlockstatesyncsvc.NewService,
	chatlockstatesyncpersistsvc.NewService,

	chatlockstatesynchandler.NewHandler,

	// DIRECT_MESSAGE_DELETE_CHAT_SYNC persists through
	// DeviceEventStore AppendBatch (directmessagedeletechatpersist, no
	// idempotency keys) and emits with the store-assigned seqs — no
	// Redis INCR / Kafka on this path.
	directmessagedeletechatsyncsvc.NewService,
	directmessagedeletechatpersistsvc.NewService,

	directmessagedeletechatsynchandler.NewHandler,

	// EDIT_DIRECT_MESSAGE — structural twin of DIRECT_MESSAGE_SEND.
	// Persists through DeviceEventStore AppendBatch
	// (editdirectmessagepersist, no idempotency keys) and emits with
	// the store-assigned seqs via the two emitters below — no Redis
	// INCR / Kafka on this path. Receiver rows are skipped when the
	// receiver has blocked the sender; companion rows always exist.

	editdirectmessagedeliverysvc.NewService,
	editdirectmessagesendersyncsvc.NewService,
	editdirectmessagepersistsvc.NewService,

	editdirectmessagehandler.NewHandler,

	userpresenceupdateuc.NewService,
	wire.Bind(new(userpresenceupdateuc.UseCase), new(*userpresenceupdateuc.Service)),
	userpresenceupdatehandler.NewHandler,

	userpresencecontactsuc.NewService,
	wire.Bind(new(userpresencecontactsuc.UseCase), new(*userpresencecontactsuc.Service)),
	userpresencecontactshandler.NewHandler,

	appstateuc.NewService,
	wire.Bind(new(appstateuc.UseCase), new(*appstateuc.Service)),
	provideAppStateDeviceOnlineSubject,
	provideAppStateDeviceOfflineSubject,
	appstatehandler.NewHandler,

	// GET_MY_DEVICES — read-through handler over the per-user
	// device HASH cache. Depends on UserDeviceQueryService (also
	// consumed by IDENTIFY for the EnsureUserDevicesCached warmup).
	getmydeviceshandler.NewHandler,

	// GET_USER_DEVICES — sibling of GET_MY_DEVICES that returns
	// ANOTHER user's device IDs (no current-device exclusion;
	// self-lookup rejected with BAD_REQUEST). Same dependency
	// graph as the GET_MY_DEVICES handler; the only new logic is
	// payload validation + self-lookup check in the handler body.
	getuserdeviceshandler.NewHandler,

	// GET_MY_FULL_DEVICES — ADMIN-ONLY variant of GET_MY_DEVICES
	// that returns full UserDeviceInfo objects (HGETALL + parse)
	// via UserDeviceQueryService.GetOtherUserDevices. Admin role
	// is enforced inline in the handler (FIRST, before any
	// service call) so non-admin requests do zero downstream work.
	getmyfulldeviceshandler.NewHandler,

	// group:chat:join — open-group signal (CHAT_JOIN counterpart).
	// Parallel roster + last-seen; when open: async SubscribeGroup +
	// getgroupmembersonline → members:online:ack.
	groupchatjoinuc.NewService,
	wire.Bind(new(groupchatjoinuc.UseCase), new(*groupchatjoinuc.Service)),
	groupchatjoinhandler.NewHandler,

	// group:chat:leave — close-group signal (CHAT_LEAVE counterpart).
	// Same gates as join; when last-seen open: async UnsubscribeGroup.
	// No leave ack / members-online.
	groupchatleaveuc.NewService,
	wire.Bind(new(groupchatleaveuc.UseCase), new(*groupchatleaveuc.Service)),
	groupchatleavehandler.NewHandler,

	// group:fence — member read of the GMS roster fence.
	// Session userId is placed in the gRPC body; GMS enforces
	// active membership (NOT_GROUP_MEMBER / GROUP_NOT_FOUND).
	getgroupfenceuc.NewService,
	wire.Bind(new(getgroupfenceuc.UseCase), new(*getgroupfenceuc.Service)),
	getgroupfencehandler.NewHandler,

	// group:send:message — persist one group ciphertext into GMS.
	// Originating socket ack only; no member fan-out this phase.
	sendgroupmessageuc.NewService,
	wire.Bind(new(sendgroupmessageuc.UseCase), new(*sendgroupmessageuc.Service)),
	sendgroupmessagehandler.NewHandler,

	// group:keys:get — batch SKDM lookup for the session device.
	// Hits only; miss omitted from keys (not group:notfound).
	getsenderkeysuc.NewService,
	wire.Bind(new(getsenderkeysuc.UseCase), new(*getsenderkeysuc.Service)),
	getsenderkeyshandler.NewHandler,

	// group:keys:put — SKDM upsert without ciphertext; fence-gated
	// like send. No recipient fan-out; recipients pull via keys:get.
	putsenderkeysuc.NewService,
	wire.Bind(new(putsenderkeysuc.UseCase), new(*putsenderkeysuc.Service)),
	putsenderkeyshandler.NewHandler,

	// group:devices:register — web-only upsert of session device into
	// one group's group_devices. Web gate is enforced in the handler;
	// GMS does not know about web vs mobile.
	registergroupdeviceuc.NewService,
	wire.Bind(new(registergroupdeviceuc.UseCase), new(*registergroupdeviceuc.Service)),
	registergroupdevicehandler.NewHandler,

	// group:devices:get — member read of group_devices; not web-gated.
	getgroupdevicesuc.NewService,
	wire.Bind(new(getgroupdevicesuc.UseCase), new(*getgroupdevicesuc.Service)),
	getgroupdeviceshandler.NewHandler,

	// getgroupmembersonline usecase — shared by group:chat:join async
	// push (no standalone inbound Socket.IO event).
	getgroupmembersonlineuc.NewService,
	wire.Bind(new(getgroupmembersonlineuc.UseCase), new(*getgroupmembersonlineuc.Service)),

	// group:delete:message — append a DELETE control row for one group
	// message. No fence, no fan-out. Not group-service delete-group.
	deletegroupmessageuc.NewService,
	wire.Bind(new(deletegroupmessageuc.UseCase), new(*deletegroupmessageuc.Service)),
	deletegroupmessagehandler.NewHandler,

	// group:delete:message:me — delete-for-me: hide rows for the session
	// user. No fence, no fan-out. Not everyone-delete.
	hidegroupmessageuc.NewService,
	wire.Bind(new(hidegroupmessageuc.UseCase), new(*hidegroupmessageuc.Service)),
	hidegroupmessagehandler.NewHandler,

	// group:edit:message — append one EDIT row for an original body.
	// Fence like send; not-owner → ACCESS_DENIED; no fan-out.
	editgroupmessageuc.NewService,
	wire.Bind(new(editgroupmessageuc.UseCase), new(*editgroupmessageuc.Service)),
	editgroupmessagehandler.NewHandler,

	// group:clear:chat — personal watermark (clear chat for me). No
	// fence, no fan-out. Not per-id hide, not delete-for-everyone.
	cleargroupmessagesuc.NewService,
	wire.Bind(new(cleargroupmessagesuc.UseCase), new(*cleargroupmessagesuc.Service)),
	cleargroupmessageshandler.NewHandler,

	// group:read:mark — client-supplied forward-only read watermark;
	// no fence; own-device sync only (no separate ack); not clear/hide.
	markgroupreaduc.NewService,
	wire.Bind(new(markgroupreaduc.UseCase), new(*markgroupreaduc.Service)),
	markgroupreadhandler.NewHandler,

	// group:unread:get — batch badge read for client-named groups;
	// read-only, membership-gated in GMS, caller socket only.
	getgroupunreaduc.NewService,
	wire.Bind(new(getgroupunreaduc.UseCase), new(*getgroupunreaduc.Service)),
	provideMaxUnreadGroups,
	getgroupunreadhandler.NewHandler,

	// group:messages:list — one newest-first history page; read-only;
	// miss → group:notfound; caller socket only.
	listgroupmessagesuc.NewService,
	wire.Bind(new(listgroupmessagesuc.UseCase), new(*listgroupmessagesuc.Service)),
	provideMaxListPage,
	listgroupmessageshandler.NewHandler,

	// group:message:delivered — recipient delivered batch → GMS
	// AckGroupMessageDelivered; originating-socket ack only.
	ackgroupmessagedelivereduc.NewService,
	wire.Bind(new(ackgroupmessagedelivereduc.UseCase), new(*ackgroupmessagedelivereduc.Service)),
	ackgroupmessagedeliveredhandler.NewHandler,

	// group:message:read — reader read batch → GMS
	// AckGroupMessageRead; originating-socket ack only.
	ackgroupmessagereaduc.NewService,
	wire.Bind(new(ackgroupmessagereaduc.UseCase), new(*ackgroupmessagereaduc.Service)),
	ackgroupmessagereadhandler.NewHandler,

	// group:message:info — sender-only receipt detail → GMS
	// GetGroupMessageReceipts; originating-socket ack only.
	getgroupmessageinfouc.NewService,
	wire.Bind(new(getgroupmessageinfouc.UseCase), new(*getgroupmessageinfouc.Service)),
	getgroupmessageinfohandler.NewHandler,

	// CALL_START — entry point of the voice/video call-signaling
	// flow. Reuses the existing UUIDv7 generator (bound here to the
	// call-room id interface); callpermission composes block +
	// account + contact services for the caller→callee guard;
	// callstate owns the Redis room state + TTL.

	callpermissionsvc.NewService,
	wire.Bind(new(callpermissionsvc.CallPermissionService), new(*callpermissionsvc.Service)),

	wire.Bind(new(call.CallRoomIDGenerator), new(*uuidinfra.UUIDv7Generator)),

	provideCallState,
	wire.Bind(new(call.CallStateStore), new(*callstatesvc.Service)),

	// PeerConnectionQualityFanOut — NATS producer.quality.* →
	// CALL_PEER_CONNECTION_QUALITY to other call members. Used by
	// the mediaevent subject handler; not a socket inbound event.
	callpeerconnectionqualitysvc.NewService,
	wire.Bind(new(call.PeerConnectionQualityFanOut), new(*callpeerconnectionqualitysvc.Service)),

	// CallIncomingNotificationProcessor — triggers a call:incoming
	// push in CALL_START after the CALL_INCOMING realtime fan-out
	// when the callee's PRIMARY (mobile) device is offline and push
	// notifications are not turned off (UserAccountService). Same
	// async / online-gated shape as MessageNotificationProcessor.
	callincomingnotificationsvc.NewService,
	wire.Bind(new(call.CallIncomingNotificationProcessor), new(*callincomingnotificationsvc.Service)),

	// CALL_INCOMING persist + emit — one DeviceEventStore AppendBatch
	// for every callee device, then emit with the store-assigned seqs.
	callincomingpersistsvc.NewService,

	callstarthandler.NewHandler,

	// CALL_REJECTED (inbound) — the callee declines an incoming call.
	// Reuses the callstate store (GetCall) and the standardized emitter.

	callrejecthandler.NewHandler,

	// CALL_RINGING_ACCEPTED (inbound) — the callee accepts the ringing
	// invite (pre-media). Reuses the callstate store (RequireCall) and
	// routes the same event name to the caller's initiating device.

	callringingacceptedhandler.NewHandler,

	// CALL_ACCEPT (inbound) — the callee accepts an incoming call.
	// Reuses callstate (GetCall/AddCallMember) and the
	// media gRPC client (CoturnConfig for TURN credentials).

	callaccepthandler.NewHandler,

	// CALL_JOIN_WITH_WEBRTC (inbound) — combined join + send/recv
	// transport create. Replaces CALL_JOIN and CALL_CREATE_WEBRTC.

	calljoinwithwebrtchandler.NewHandler,

	// CALL_CONNECT_WEBRTC (inbound) — second WebRTC handshake step;
	// forwards client DTLS params to the media service
	// (ConnectWebRtcTransport). Reuses callstate.GetCall + media client.

	callconnectwebrtchandler.NewHandler,

	// CALL_RESTART_ICE (inbound) — short ICE blip on a live PC.
	// RequireCallMember + media.RestartIce; no Redis writes, no fan-out.

	callrestarticehandler.NewHandler,

	// CALL_PRODUCE (inbound) — a participant publishes a media stream.
	// First dual-emit call event: ack to the producer + a
	// CALL_NEW_PRODUCER broadcast to the rest of the call room.

	callproducehandler.NewHandler,

	// CALL_CONSUME (inbound) — a participant subscribes to another's
	// producer. Single-emit (no broadcast); forwards the full Consume
	// response to the requesting socket.

	callconsumehandler.NewHandler,

	// CALL_SET_PREFERRED_LAYERS (inbound) — cap preferred spatial /
	// optional temporal layer on an existing consumer. Thin forwarder
	// to MediaService.SetConsumerPreferredLayers; single-socket ack.

	callsetpreferredlayershandler.NewHandler,

	// CALL_GET_PRODUCERS (inbound) — poll the room's existing producers
	// (mid-call joiners). Simplest call event: lookup + forward, no
	// broadcast, empty list is a valid success.

	callgetproducershandler.NewHandler,

	// CALL_MUTE_TOGGLE (inbound) — mute OR unmute via muted bool.
	// Success: CALL_MUTE_TOGGLE_ACK to the sender; other members get
	// CALL_MUTED / CALL_UNMUTED.

	callmutetogglehandler.NewHandler,

	// CALL_STATUS (inbound) — read a call room's current state. Pure
	// gateway read (no media RPC): RequireCall + caller-OR-callee, then
	// a projection of the stored record back to the asking socket.

	callstatushandler.NewHandler,

	// CALL_RECONNECTED (inbound) — a participant announces mid-call
	// reconnection. RequireCall + AllowsAccept, then fan-out
	// call:reconnected { callRoomId } to other call members
	// (sender device excluded via ListCallMembers).

	callreconnectedhandler.NewHandler,

	// CALL_LEAVED (inbound) — a participant leaves. chatType-
	// conditional: DIRECT ends the call (evict all sockets); GROUP
	// drops only the leaver. Parallel LeaveRoom gRPC + members SREM,
	// then broadcasts call:ended to the room.

	// CallEndedNotificationProcessor — triggers a call:ended push
	// in CALL_LEAVED after the CALL_ENDED realtime fan-out when the
	// caller cancels a still-pending (ringing) call and the callee's
	// PRIMARY (mobile) device is offline and push notifications are
	// not turned off (UserAccountService). Same async / online-gated
	// shape as CallIncomingNotificationProcessor.
	callendednotificationsvc.NewService,
	wire.Bind(new(call.CallEndedNotificationProcessor), new(*callendednotificationsvc.Service)),

	callleavedhandler.NewHandler,

	provideRegistrars,
)

// grpcSet wires the gRPC connection manager and every per-service
// client adapter. Adding a new gRPC service: append its New
// constructor and the matching wire.Bind for its port. Nothing else
// in this file needs to change.
var grpcSet = wire.NewSet(
	// Resilience metrics sink shared by every connection's retry +
	// circuit-breaker interceptors. AtomicMetrics is dependency-free; a
	// Prometheus adapter can drop in behind resilience.Metrics later.
	resilience.NewAtomicMetrics,
	wire.Bind(new(resilience.Metrics), new(*resilience.AtomicMetrics)),

	manager.New,

	userpresenceclient.New,
	wire.Bind(new(port.UserPresenceClient), new(*userpresenceclient.Client)),

	useraccountclient.New,
	wire.Bind(new(port.UserAccountClient), new(*useraccountclient.Client)),

	mediaclient.New,
	wire.Bind(new(port.MediaClient), new(*mediaclient.Client)),

	// UserDeviceCacheClient — gateway → signal-keys UserDeviceService
	// (CacheUserDevices). Consumed by userdevicequery on Redis miss.
	userdevicecacheclient.New,
	wire.Bind(new(port.UserDeviceCacheClient), new(*userdevicecacheclient.Client)),

	// DeviceEventStoreClient — gateway → device-event-store-service.
	// Used by Phase 3 device replay (devicereplay.LoadBatch).
	deviceeventstoreclient.New,
	wire.Bind(new(port.DeviceEventStoreClient), new(*deviceeventstoreclient.Client)),

	// ChatStateClient — gateway → message-state-service ChatStateService.
	// Used by the ack handlers' duplicate check and by IDENTIFY's chatStates.
	messagestateclient.NewChatStateClient,
	wire.Bind(new(port.ChatStateClient), new(*messagestateclient.ChatStateClient)),

	// GroupInternalClient — gateway → group-service (s2s, x-api-key).
	// Used by GroupInfoService (cache-first) and groupevent.Handler
	// (group.updated / group.settings_updated roster lookup).
	groupclient.New,
	wire.Bind(new(port.GroupInternalClient), new(*groupclient.Client)),

	// GroupMessagingClient — gateway → group-messaging-service (s2s).
	// Constructed this phase; ZERO method consumers. Later group-chat
	// handlers will inject the port.
	groupmessagingclient.New,
	wire.Bind(new(port.GroupMessagingClient), new(*groupmessagingclient.Client)),
)

// asyncSet wires the bounded worker pool that backs the AsyncRunner
// port. The use case depends only on the port; replacing the pool with
// a queue-backed runner later is one swap here.
var asyncSet = wire.NewSet(
	async.New,
	wire.Bind(new(port.AsyncRunner), new(*async.Runner)),
)

// kafkaConsumerSet wires the reusable Kafka consumer framework: every
// per-topic handler implementing port.TopicHandler, the aggregator
// that gathers them into a slice, and the ConsumerRunner that owns
// the Sarama lifecycle. Adding a new consumer = append a constructor
// here AND a parameter to provideTopicHandlers; nothing else changes.
var kafkaConsumerSet = wire.NewSet(
	usercontactsupdatedhandler.NewHandler,
	userblockingeventshandler.NewHandler,
	useraccountsettingshandler.NewHandler,
	// EPHEMERAL low-OPK nudge consumer — emits via port.Emitter
	// to the target device's UserDevice room. Does NOT route
	// through the device-event substrate (no device_seq, no
	// durable store, no replay). See the package doc for the
	// load-bearing "ephemeral" rationale.
	keybundleopklowhandler.NewHandler,
	// EPHEMERAL device-list-changed nudge consumer — decodes Kafka
	// and delegates to DevicesChangedFanOut (owner RouteToUser +
	// presence subscribers). Same split as mediaevent → quality
	// fan-out.
	userdeviceschangedhandler.NewHandler,
	// session-logout consumer — decodes Kafka and delegates to
	// LogoutFanOut (substrate SESSION_LOGOUT per device, then
	// user:update:devices to presence subscribers).
	usersessionslogoutrequestedhandler.NewHandler,
	// NOTIFICATION consumer — RAW PAYLOAD (deliberate departure
	// from the messaging.KafkaEnvelope[T] convention; see
	// internal/application/messaging/sendnotification and
	// internal/domain/notification for the rationale). Four-layer
	// chain: Consumer → notificationhandler.Service →
	// notificationdispatcher.Service → port.NotificationProvider
	// (currently the placeholder push provider). Infrastructure
	// groundwork — no business flow consumes the publisher yet.
	sendnotificationconsumer.NewConsumer,
	// PROFILE-PICTURE-EVENTS consumer (Phase 2: contact fan-out +
	// multi-device sync). The consumer-facing Handler owns
	// deserialisation + action branching and delegates each action to
	// the inner ProfilePictureEventHandler use-case; the binding below
	// points that interface at the real SyncHandler implementation.
	userprofilepictureeventshandler.NewHandler,
	userprofilepictureeventshandler.NewSyncHandler,
	wire.Bind(
		new(userprofilepictureeventshandler.ProfilePictureEventHandler),
		new(*userprofilepictureeventshandler.SyncHandler),
	),
	// GROUP-EVENTS consumer. Decode + action branch; group.created
	// delegates to StateChangedFanOut (group:state:changed).
	// group.updated and group.settings_updated look up the live
	// roster via GroupInfoService and fan out to those members.
	// group.member_added fans out group.you_were_added to the added
	// userIds and group.member_added {groupId, userIds, version} to
	// remaining members. group.member_removed fans out group.you_were_removed
	// to the removed userId and group.member_removed {groupId, userId, version}
	// to remaining members. group.member_left fans out group.you_left
	// to the leaving userId and group.member_left {groupId, userId, version}
	// to remaining members. group.member_role_changed fans out
	// group.your_role_changed to the affected userId and
	// group.member_role_changed {groupId, userId, fromRole, toRole, version}
	// to remaining members. group.ownership_transferred fans out
	// group.you_became_owner to the new owner and
	// group.ownership_transferred {groupId, newOwnerId, previousOwnerId, version}
	// to remaining members. group.deleted fans out group.deleted
	// to memberIds.
	groupeventhandler.NewHandler,
	// GROUP-MESSAGING receipt ticks. One topic/action; delivered vs
	// read via data.status. Handler decodes and delegates to
	// ReceiptStatusFanOut (sender RouteToUser).
	groupreceiptstatushandler.NewHandler,
	provideTopicHandlers,
	kafka.NewConsumerRunner,
)

// natsConsumerSet wires inbound NATS SubjectHandlers (QueueSubscribe
// under NATS_CONSUMER_QUEUE_GROUP). Presence fan-out moved here from
// Kafka; adding a new NATS consumer = append constructor here AND a
// parameter to provideSubjectHandlers.
var natsConsumerSet = wire.NewSet(
	provideUserPresenceSubject,
	userpresencehandler.NewHandler,
	provideMediaEventSubject,
	mediaeventhandler.NewHandler,
	provideSubjectHandlers,
	natsinfra.NewConsumerRunner,
)

// applicationServicesSet wires the reusable application-layer services
// (cache-first orchestrators that compose ports). Future consumers
// inject the interface; future services append a constructor + binding
// here.
var applicationServicesSet = wire.NewSet(
	accountsvc.NewService,
	wire.Bind(new(accountsvc.UserAccountService), new(*accountsvc.Service)),

	providePresenceSubscriber,
	wire.Bind(new(presencesubscribersvc.PresenceSubscriber), new(*presencesubscribersvc.Service)),

	// DevicesChangedFanOut — Kafka user.devices.changed →
	// user:update:devices to owner + presence subscribers. Used by
	// the userdeviceschanged topic handler; not a socket inbound event.
	userupdatedevicessvc.NewService,
	wire.Bind(new(userdevice.DevicesChangedFanOut), new(*userupdatedevicessvc.Service)),

	// SESSION_LOGOUT persists through DeviceEventStore AppendBatch and
	// emits via eventdispatcher.EmitAssigned (concrete *Service).
	sessionlogoutsvc.NewService,
	wire.Bind(new(domainsession.LogoutFanOut), new(*sessionlogoutsvc.Service)),

	// user:sync:contacts persists through DeviceEventStore AppendBatch
	// and emits via eventdispatcher.EmitAssigned (concrete *Service).
	usersynccontactssvc.NewService,
	wire.Bind(new(domaincontact.SyncFanOut), new(*usersynccontactssvc.Service)),

	// StateChangedFanOut — Kafka group.events → group:state:changed
	// {action, data} to memberIds. Same split as userdeviceschanged
	// → DevicesChangedFanOut.
	groupstatechangedsvc.NewService,
	wire.Bind(new(domaingroup.StateChangedFanOut), new(*groupstatechangedsvc.Service)),

	// ReceiptStatusFanOut — Kafka group-messaging receipt ticks →
	// group:message:delivered / group:message:read to every device of
	// the sender via DeviceEventStore Correlate (same shape as
	// usercontactsupdated → usersynccontacts).
	groupmessagereceiptsvc.NewService,
	wire.Bind(new(domaingroupmessaging.ReceiptStatusFanOut), new(*groupmessagereceiptsvc.Service)),

	userblocksvc.NewService,
	wire.Bind(new(userblocksvc.UserBlockService), new(*userblocksvc.Service)),

	userpresencesvc.NewService,
	wire.Bind(new(userpresencesvc.UserPresenceService), new(*userpresencesvc.Service)),

	usercontactsvc.NewService,
	wire.Bind(new(usercontactsvc.UserContactService), new(*usercontactsvc.Service)),

	groupinfosvc.NewService,
	wire.Bind(new(groupinfosvc.GroupInfoService), new(*groupinfosvc.Service)),

	privacypolicysvc.NewService,
	wire.Bind(new(privacypolicysvc.PrivacyPolicyService), new(*privacypolicysvc.Service)),

	presenceresolversvc.NewService,
	wire.Bind(new(presenceresolversvc.PresenceResolver), new(*presenceresolversvc.Service)),

	// Device-event substrate. Callers persist through DeviceEventStore
	// AppendBatch, then emit via eventdispatcher.EmitAssigned; the
	// dispatcher depends only on the routing Dispatcher.
	eventdispatchersvc.NewService,

	// Phase 3 sync stack. Per-device runtime state +
	// DeviceEventStore gRPC replay + IDENTIFY/DEVICE_SYNC_NEXT
	// orchestration. The wire-transformer registry is built by a
	// provider that aggregates each per-event wire.go's
	// WireMappings() so replay can reconstruct realtime wire
	// shapes from stored payloads.
	provideWireTransformerRegistry,
	devicereplaysvc.NewService,
	devicesyncsvc.NewService,
	devicesyncnexthandler.NewHandler,

	// Bootstrap Sync — Phase 1. The bootstrap service owns the Redis
	// session lifecycle (primary-device lookup + idempotent
	// create-or-reuse via SET NX EX); the handler is the
	// sync:device:request_bootstrap transport seam. The session id is
	// the server-owned UUIDv7 (same generator bound for message/call
	// ids, exposed to this domain via its own SessionIDGenerator).
	provideDeviceBootstrap,
	wire.Bind(new(devicebootstrapsvc.BootstrapService), new(*devicebootstrapsvc.Service)),
	provideBootstrapScopeLastMessageCount,
	provideChatsBatchSize,
	provideBootstrapEstimatedSecondsPerBatch,
	provideBootstrapEstimatedDurationMax,
	provideBootstrapTimeout,
	syncdevicerequestbootstraphandler.NewHandler,
	// Phase 4 — the primary device's silent acceptance
	// (sync:device:bootstrap:accepted), advancing the session
	// pending → in_progress. Reuses the same BootstrapService.
	syncdevicebootstrapacceptedhandler.NewHandler,
	// Phase 2 — batch transfer (sync:device:bootstrap:batch). Reuses the
	// same BootstrapService (persist-first + atomic CAS advance), relays
	// to the targetDeviceId web device via sync:device:bootstrap:data.
	syncdevicebootstrapbatchhandler.NewHandler,
	// Read-only session-info query (sync:device:bootstrap:session:info).
	syncdevicebootstrapsessioninfohandler.NewHandler,
	syncdevicebootstrapgetconversionshandler.NewHandler,
	syncdevicebootstrapcompletedhandler.NewHandler,

	// IDENTIFY cache-warmup bootstrap. Depends on the Cache port,
	// KafkaPublisher, and AsyncRunner — all already provided
	// above. Bound to the package's interface so the IDENTIFY
	// handler depends on the abstraction.
	usercachebootstrapsvc.NewService,
	wire.Bind(new(usercachebootstrapsvc.UserCacheBootstrapService), new(*usercachebootstrapsvc.Service)),

	// User-device query service — reusable abstraction over the
	// per-user device HASH cache (user:{userID}:devices). Owns the
	// EXISTS → on-miss-gRPC-hydrate → re-EXISTS → HGETALL → exclude
	// orchestration. CONSUMERS:
	//
	//   - IDENTIFY handler (via EnsureUserDevicesCached — fire-and-
	//     forget cache warmup, sibling of the Kafka-based
	//     usercachebootstrap). Replaces the retired
	//     userdevicebootstrap service.
	//   - GET_MY_DEVICES handler (via GetOtherUserDeviceIDs).
	//
	// Future events that need device IDs consume this service
	// rather than re-implementing the orchestration.
	userdevicequerysvc.NewService,
	wire.Bind(new(userdevicequerysvc.UserDeviceQueryService), new(*userdevicequerysvc.Service)),

	devicelastactivitysvc.NewService,
	wire.Bind(new(devicelastactivitysvc.DeviceLastActivityService), new(*devicelastactivitysvc.Service)),

	// AdminOnlineDeviceService — gateway-owned Redis key tracking the
	// device an ADMIN user is currently connected on
	// (admin:online-device:{userID} = deviceID, 30-min TTL). Written
	// on IDENTIFY and deleted on disconnect, both gated on the
	// session's admin role. See adminonlinedevice package +
	// keys.AdminOnlineDevice for the contract.
	provideAdminOnlineDevice,
	wire.Bind(new(adminonlinedevicesvc.AdminOnlineDeviceService), new(*adminonlinedevicesvc.Service)),

	// NOTIFICATION infrastructure stack — four-layer chain:
	// Consumer → Handler → Dispatcher → Provider. Pure groundwork:
	// no business flow consumes the publisher today; the consumer
	// path runs end-to-end with the placeholder push provider
	// (logs "would deliver" + returns nil). The real FCM / APNS
	// integration replaces ONLY the push provider; the rest of the
	// chain is unchanged. See internal/domain/notification +
	// internal/application/messaging/sendnotification for the
	// deliberate envelope departure documented at both ends.
	pushprovider.NewProvider,
	wire.Bind(new(port.NotificationProvider), new(*pushprovider.Provider)),
	notificationdispatchersvc.NewService,
	notificationhandlersvc.NewService,
	notificationpublishersvc.NewService,

	// Permanent per-socket session store. Populated at connect time
	// by hello.OnConnect from the gateway-injected JWT headers.
	socketsession.NewSocketSessionStore,

	// Permanent per-event authentication validator. Every protected
	// event flows through this via the s.Use(...) middleware in
	// socketiohandler.Install. Stateless; depends only on the store —
	// it re-validates the in-memory session (incl. token expiry) with
	// no Redis read.
	socketsession.NewSocketAuthValidator,

	// Permanent disconnect-cleanup handler. Reads the session,
	// leaves rooms, publishes device-offline on NATS. Bound to the
	// package's interface so the installer depends on the
	// abstraction (testable, swappable).
	disconnectuc.NewService,
	wire.Bind(new(disconnectuc.Handler), new(*disconnectuc.Service)),
	provideDeviceOfflineSubject,

	// TODO(cleanup): temporary IDENTIFY handler — remove with the
	// identify package. Leaves the three socketsession.* providers
	// above intact.
	provideIdentifyAckConfig,
	provideDeviceOnlineSubject,
	identifyhandler.NewHandler,

	// auth:access-token:resume — mobile client re-validates a freshly
	// refreshed access token to resume the connection in place. The
	// verifier reads JWT_MOBILE_ACCESS_SECRET (config.JWTCfg).
	jwtinfra.NewMobileAccessVerifier,
	wire.Bind(new(port.AccessTokenVerifier), new(*jwtinfra.MobileAccessVerifier)),
	resumeaccesstokenuc.NewUseCase,
	resumeaccesstokenhandler.NewHandler,
)

var appSet = wire.NewSet(wire.Struct(new(app), "*"))

func initializeApp(ctx context.Context, cfg *config.Config) (*app, func(), error) {
	wire.Build(configSet, infraSet, gatewaySet, routingSet, handlersSet, grpcSet, asyncSet, applicationServicesSet, kafkaConsumerSet, natsConsumerSet, appSet)
	return nil, nil, nil
}
