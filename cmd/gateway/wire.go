//go:build wireinject

package main

import (
	"context"

	"github.com/google/wire"

	groupeventhandler "socket-gateway-service/internal/application/messaging/groupevent"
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
	archivechatsyncsvc "socket-gateway-service/internal/application/service/archivechatsync"
	archivechatsyncpersistsvc "socket-gateway-service/internal/application/service/archivechatsyncpersist"
	archivechatsyncvalidatorsvc "socket-gateway-service/internal/application/service/archivechatsyncvalidator"
	callacceptvalidatorsvc "socket-gateway-service/internal/application/service/callacceptvalidator"
	callconnectwebrtcvalidatorsvc "socket-gateway-service/internal/application/service/callconnectwebrtcvalidator"
	callconsumevalidatorsvc "socket-gateway-service/internal/application/service/callconsumevalidator"
	callendednotificationsvc "socket-gateway-service/internal/application/service/callendednotification"
	callgetproducersvalidatorsvc "socket-gateway-service/internal/application/service/callgetproducersvalidator"
	callincomingnotificationsvc "socket-gateway-service/internal/application/service/callincomingnotification"
	callincomingpersistsvc "socket-gateway-service/internal/application/service/callincomingpersist"
	calljoinwithwebrtcvalidatorsvc "socket-gateway-service/internal/application/service/calljoinwithwebrtcvalidator"
	callleavedvalidatorsvc "socket-gateway-service/internal/application/service/callleavedvalidator"
	callmutetogglevalidatorsvc "socket-gateway-service/internal/application/service/callmutetogglevalidator"
	callpeerconnectionqualitysvc "socket-gateway-service/internal/application/service/callpeerconnectionquality"
	callpermissionsvc "socket-gateway-service/internal/application/service/callpermission"
	callproducevalidatorsvc "socket-gateway-service/internal/application/service/callproducevalidator"
	callreconnectedvalidatorsvc "socket-gateway-service/internal/application/service/callreconnectedvalidator"
	callrejectvalidatorsvc "socket-gateway-service/internal/application/service/callrejectvalidator"
	callrestarticevalidatorsvc "socket-gateway-service/internal/application/service/callrestarticevalidator"
	callringingacceptedvalidatorsvc "socket-gateway-service/internal/application/service/callringingacceptedvalidator"
	callsetpreferredlayersvalidatorsvc "socket-gateway-service/internal/application/service/callsetpreferredlayersvalidator"
	callstartvalidatorsvc "socket-gateway-service/internal/application/service/callstartvalidator"
	callstatesvc "socket-gateway-service/internal/application/service/callstate"
	callstatusvalidatorsvc "socket-gateway-service/internal/application/service/callstatusvalidator"
	chatstateacksvc "socket-gateway-service/internal/application/service/chatstateack"
	chatstatepublishersvc "socket-gateway-service/internal/application/service/chatstatepublisher"
	devicebootstrapsvc "socket-gateway-service/internal/application/service/devicebootstrap"
	devicereplaysvc "socket-gateway-service/internal/application/service/devicereplay"
	devicesyncsvc "socket-gateway-service/internal/application/service/devicesync"
	directmessageclearpersistsvc "socket-gateway-service/internal/application/service/directmessageclearpersist"
	directmessageclearsyncsvc "socket-gateway-service/internal/application/service/directmessageclearsync"
	directmessageclearsyncvalidatorsvc "socket-gateway-service/internal/application/service/directmessageclearsyncvalidator"
	directmessagedeletechatpersistsvc "socket-gateway-service/internal/application/service/directmessagedeletechatpersist"
	directmessagedeletechatsyncsvc "socket-gateway-service/internal/application/service/directmessagedeletechatsync"
	directmessagedeletechatsyncvalidatorsvc "socket-gateway-service/internal/application/service/directmessagedeletechatsyncvalidator"
	directmessagedeleteforeveryonepersistsvc "socket-gateway-service/internal/application/service/directmessagedeleteforeveryonepersist"
	directmessagedeleteforeveryonesyncsvc "socket-gateway-service/internal/application/service/directmessagedeleteforeveryonesync"
	directmessagedeleteforeveryonesyncvalidatorsvc "socket-gateway-service/internal/application/service/directmessagedeleteforeveryonesyncvalidator"
	directmessagedeleteformepersistsvc "socket-gateway-service/internal/application/service/directmessagedeleteformepersist"
	directmessagedeleteformesyncsvc "socket-gateway-service/internal/application/service/directmessagedeleteformesync"
	directmessagedeleteformesyncvalidatorsvc "socket-gateway-service/internal/application/service/directmessagedeleteformesyncvalidator"
	directmessagedeliveredackvalidatorsvc "socket-gateway-service/internal/application/service/directmessagedeliveredackvalidator"
	directmessagedeliverysvc "socket-gateway-service/internal/application/service/directmessagedelivery"
	directmessageidsvc "socket-gateway-service/internal/application/service/directmessageid"
	directmessagenotificationsvc "socket-gateway-service/internal/application/service/directmessagenotification"
	directmessageresponsesvc "socket-gateway-service/internal/application/service/directmessageresponse"
	directmessageseenackvalidatorsvc "socket-gateway-service/internal/application/service/directmessageseenackvalidator"
	directmessagesendersyncsvc "socket-gateway-service/internal/application/service/directmessagesendersync"
	directmessagesendpersistsvc "socket-gateway-service/internal/application/service/directmessagesendpersist"
	directmessagevalidatorsvc "socket-gateway-service/internal/application/service/directmessagevalidator"
	editdirectmessagedeliverysvc "socket-gateway-service/internal/application/service/editdirectmessagedelivery"
	editdirectmessagepersistsvc "socket-gateway-service/internal/application/service/editdirectmessagepersist"
	editdirectmessagesendersyncsvc "socket-gateway-service/internal/application/service/editdirectmessagesendersync"
	editdirectmessagevalidatorsvc "socket-gateway-service/internal/application/service/editdirectmessagevalidator"
	eventdispatchersvc "socket-gateway-service/internal/application/service/eventdispatcher"
	groupinfosvc "socket-gateway-service/internal/application/service/groupinfo"
	groupstatechangedsvc "socket-gateway-service/internal/application/service/groupstatechanged"
	notificationdispatchersvc "socket-gateway-service/internal/application/service/notificationdispatcher"
	notificationhandlersvc "socket-gateway-service/internal/application/service/notificationhandler"
	notificationpublishersvc "socket-gateway-service/internal/application/service/notificationpublisher"
	pinchatsyncsvc "socket-gateway-service/internal/application/service/pinchatsync"
	pinchatsyncpersistsvc "socket-gateway-service/internal/application/service/pinchatsyncpersist"
	pinchatsyncvalidatorsvc "socket-gateway-service/internal/application/service/pinchatsyncvalidator"
	presenceresolversvc "socket-gateway-service/internal/application/service/presenceresolver"
	presencesubscribersvc "socket-gateway-service/internal/application/service/presencesubscriber"
	privacypolicysvc "socket-gateway-service/internal/application/service/privacypolicy"
	sessionlogoutsvc "socket-gateway-service/internal/application/service/sessionlogout"
	socketerrorsvc "socket-gateway-service/internal/application/service/socketerror"
	userblocksvc "socket-gateway-service/internal/application/service/userblock"
	usercachebootstrapsvc "socket-gateway-service/internal/application/service/usercachebootstrap"
	usercontactsvc "socket-gateway-service/internal/application/service/usercontact"
	devicelastactivitysvc "socket-gateway-service/internal/application/service/devicelastactivity"
	userdevicequerysvc "socket-gateway-service/internal/application/service/userdevicequery"
	userpresencesvc "socket-gateway-service/internal/application/service/userpresence"
	userupdatedevicessvc "socket-gateway-service/internal/application/service/userupdatedevices"
	usersynccontactssvc "socket-gateway-service/internal/application/service/usersynccontacts"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/internal/domain/chat/archivechat"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/chat/pinchat"
	domaincontact "socket-gateway-service/internal/domain/contact"
	domaingroup "socket-gateway-service/internal/domain/group"
	domainnotification "socket-gateway-service/internal/domain/notification"
	domainsession "socket-gateway-service/internal/domain/session"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	"socket-gateway-service/internal/domain/userdevice"
	pushprovider "socket-gateway-service/internal/infrastructure/notification/push"

	chatjoinuc "socket-gateway-service/internal/application/usecase/chatjoin"
	chatleaveuc "socket-gateway-service/internal/application/usecase/chatleave"
	chattypingenduc "socket-gateway-service/internal/application/usecase/chattypingend"
	chattypingstartuc "socket-gateway-service/internal/application/usecase/chattypingstart"
	disconnectuc "socket-gateway-service/internal/application/usecase/disconnect"
	appstateuc "socket-gateway-service/internal/application/usecase/appstate"
	"socket-gateway-service/internal/application/usecase/heartbeat"
	resumeaccesstokenuc "socket-gateway-service/internal/application/usecase/resumeaccesstoken"
	userpresencecontactsuc "socket-gateway-service/internal/application/usecase/userpresencecontacts"
	userpresenceupdateuc "socket-gateway-service/internal/application/usecase/userpresenceupdate"
	"socket-gateway-service/internal/infrastructure/async"
	cacheredis "socket-gateway-service/internal/infrastructure/cache/redis"
	"socket-gateway-service/internal/infrastructure/config"
	deviceeventstoreclient "socket-gateway-service/internal/infrastructure/grpc/client/device_event_store"
	groupclient "socket-gateway-service/internal/infrastructure/grpc/client/group"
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
	chatjoinhandler "socket-gateway-service/internal/interfaces/socketio/handler/chat/chatjoin"
	chatleavehandler "socket-gateway-service/internal/interfaces/socketio/handler/chat/chatleave"
	chattypingendhandler "socket-gateway-service/internal/interfaces/socketio/handler/chat/chattypingend"
	chattypingstarthandler "socket-gateway-service/internal/interfaces/socketio/handler/chat/chattypingstart"
	getmydeviceshandler "socket-gateway-service/internal/interfaces/socketio/handler/device/getmydevices"
	getmyfulldeviceshandler "socket-gateway-service/internal/interfaces/socketio/handler/device/getmyfulldevices"
	getuserdeviceshandler "socket-gateway-service/internal/interfaces/socketio/handler/device/getuserdevices"
	archivechatsynchandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/archivechatsync"
	directmessageclearsynchandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/directmessageclearsync"
	directmessagedeletechatsynchandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/directmessagedeletechatsync"
	directmessagedeleteforeveryonesynchandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/directmessagedeleteforeveryonesync"
	directmessagedeleteformesynchandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/directmessagedeleteformesync"
	directmessagedeliveredackhandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/directmessagedeliveredack"
	directmessageseenackhandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/directmessageseenack"
	directmessagesendhandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/directmessagesend"
	editdirectmessagehandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/editdirectmessage"
	pinchatsynchandler "socket-gateway-service/internal/interfaces/socketio/handler/directchat/pinchatsync"
	userpresencecontactshandler "socket-gateway-service/internal/interfaces/socketio/handler/presence/userpresencecontacts"
	userpresenceupdatehandler "socket-gateway-service/internal/interfaces/socketio/handler/presence/userpresenceupdate"
	appstatehandler "socket-gateway-service/internal/interfaces/socketio/handler/presence/appstate"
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

	directmessagedeliveredackvalidatorsvc.NewService,
	wire.Bind(new(directmessage.DirectMessageDeliveredAckValidator), new(*directmessagedeliveredackvalidatorsvc.Service)),

	chatstatepublishersvc.NewService,
	wire.Bind(new(port.ChatStatePublisher), new(*chatstatepublishersvc.Service)),

	chatstateacksvc.NewService,
	wire.Bind(new(chatstateacksvc.Recorder), new(*chatstateacksvc.Service)),

	directmessagedeliveredackhandler.NewHandler,

	directmessageseenackvalidatorsvc.NewService,
	wire.Bind(new(directmessage.DirectMessageSeenAckValidator), new(*directmessageseenackvalidatorsvc.Service)),

	directmessageseenackhandler.NewHandler,
	wire.Bind(new(directmessageseenackhandler.ReadReceiptsPrivacy), new(*accountsvc.Service)),

	directmessagedeleteformesyncvalidatorsvc.NewService,
	wire.Bind(new(directmessage.DirectMessageDeleteForMeSyncValidator), new(*directmessagedeleteformesyncvalidatorsvc.Service)),

	// DIRECT_MESSAGE_DELETE_FOR_ME_SYNC persists through
	// DeviceEventStore AppendBatch (directmessagedeleteformepersist, no
	// idempotency keys) and emits with the store-assigned seqs — no
	// Redis INCR / Kafka on this path.
	directmessagedeleteformesyncsvc.NewService,
	directmessagedeleteformepersistsvc.NewService,

	directmessagedeleteformesynchandler.NewHandler,

	directmessagedeleteforeveryonesyncvalidatorsvc.NewService,
	wire.Bind(new(directmessage.DirectMessageDeleteForEveryoneSyncValidator), new(*directmessagedeleteforeveryonesyncvalidatorsvc.Service)),

	// DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC persists through
	// DeviceEventStore AppendBatch (directmessagedeleteforeveryonepersist,
	// no idempotency keys) and emits with the store-assigned seqs — no
	// Redis INCR / Kafka on this path.
	directmessagedeleteforeveryonesyncsvc.NewService,
	directmessagedeleteforeveryonepersistsvc.NewService,

	directmessagedeleteforeveryonesynchandler.NewHandler,

	directmessageclearsyncvalidatorsvc.NewService,
	wire.Bind(new(directmessage.DirectMessageClearSyncValidator), new(*directmessageclearsyncvalidatorsvc.Service)),

	// DIRECT_MESSAGE_CLEAR_SYNC persists through DeviceEventStore
	// AppendBatch (directmessageclearpersist, store event_type
	// DIRECT_MESSAGE_CLEARED, no idempotency keys) and emits with the
	// store-assigned seqs — no Redis INCR / Kafka on this path.
	directmessageclearsyncsvc.NewService,
	directmessageclearpersistsvc.NewService,

	directmessageclearsynchandler.NewHandler,

	// PIN_CHAT_SYNC — structural twin of DIRECT_MESSAGE_CLEAR_SYNC.
	// Top-level array DTO, companion-only fanout via the substrate,
	// originating-device exclusion handler-side, per-event wire
	// transformer.
	pinchatsyncvalidatorsvc.NewService,
	wire.Bind(new(pinchat.PinChatSyncValidator), new(*pinchatsyncvalidatorsvc.Service)),

	// PIN_CHAT_SYNC persists through DeviceEventStore AppendBatch
	// (pinchatsyncpersist, no idempotency keys) and emits with the
	// store-assigned seqs — no Redis INCR / Kafka on this path.
	pinchatsyncsvc.NewService,
	pinchatsyncpersistsvc.NewService,

	pinchatsynchandler.NewHandler,

	// ARCHIVE_CHAT_SYNC — structural twin of PIN_CHAT_SYNC.
	// Same flow, same substrate integration, same wire shape —
	// only the semantic intent (archive vs pin) and the
	// internal/external identifiers differ.
	archivechatsyncvalidatorsvc.NewService,
	wire.Bind(new(archivechat.ArchiveChatSyncValidator), new(*archivechatsyncvalidatorsvc.Service)),

	// ARCHIVE_CHAT_SYNC persists through DeviceEventStore AppendBatch
	// (archivechatsyncpersist, no idempotency keys) and emits with the
	// store-assigned seqs — no Redis INCR / Kafka on this path.
	archivechatsyncsvc.NewService,
	archivechatsyncpersistsvc.NewService,

	archivechatsynchandler.NewHandler,

	directmessagedeletechatsyncvalidatorsvc.NewService,
	wire.Bind(new(directmessage.DirectMessageDeleteChatSyncValidator), new(*directmessagedeletechatsyncvalidatorsvc.Service)),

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
	editdirectmessagevalidatorsvc.NewService,
	wire.Bind(new(directmessage.EditDirectMessageValidator), new(*editdirectmessagevalidatorsvc.Service)),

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

	// CALL_START — entry point of the voice/video call-signaling
	// flow. Reuses the existing UUIDv7 generator (bound here to the
	// call-room id interface); callpermission composes block +
	// account + contact services for the caller→callee guard;
	// callstate owns the Redis room state + TTL.
	callstartvalidatorsvc.NewService,
	wire.Bind(new(call.StartCallValidator), new(*callstartvalidatorsvc.Service)),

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
	callrejectvalidatorsvc.NewService,
	wire.Bind(new(call.RejectCallValidator), new(*callrejectvalidatorsvc.Service)),

	callrejecthandler.NewHandler,

	// CALL_RINGING_ACCEPTED (inbound) — the callee accepts the ringing
	// invite (pre-media). Reuses the callstate store (RequireCall) and
	// routes the same event name to the caller's initiating device.
	callringingacceptedvalidatorsvc.NewService,
	wire.Bind(new(call.RingingAcceptedCallValidator), new(*callringingacceptedvalidatorsvc.Service)),

	callringingacceptedhandler.NewHandler,

	// CALL_ACCEPT (inbound) — the callee accepts an incoming call.
	// Reuses callstate (GetCall/AddCallMember) and the
	// media gRPC client (CoturnConfig for TURN credentials).
	callacceptvalidatorsvc.NewService,
	wire.Bind(new(call.AcceptCallValidator), new(*callacceptvalidatorsvc.Service)),

	callaccepthandler.NewHandler,

	// CALL_JOIN_WITH_WEBRTC (inbound) — combined join + send/recv
	// transport create. Replaces CALL_JOIN and CALL_CREATE_WEBRTC.
	calljoinwithwebrtcvalidatorsvc.NewService,
	wire.Bind(new(call.JoinWithWebRTCValidator), new(*calljoinwithwebrtcvalidatorsvc.Service)),

	calljoinwithwebrtchandler.NewHandler,

	// CALL_CONNECT_WEBRTC (inbound) — second WebRTC handshake step;
	// forwards client DTLS params to the media service
	// (ConnectWebRtcTransport). Reuses callstate.GetCall + media client.
	callconnectwebrtcvalidatorsvc.NewService,
	wire.Bind(new(call.ConnectWebRtcValidator), new(*callconnectwebrtcvalidatorsvc.Service)),

	callconnectwebrtchandler.NewHandler,

	// CALL_RESTART_ICE (inbound) — short ICE blip on a live PC.
	// RequireCallMember + media.RestartIce; no Redis writes, no fan-out.
	callrestarticevalidatorsvc.NewService,
	wire.Bind(new(call.RestartIceValidator), new(*callrestarticevalidatorsvc.Service)),

	callrestarticehandler.NewHandler,

	// CALL_PRODUCE (inbound) — a participant publishes a media stream.
	// First dual-emit call event: ack to the producer + a
	// CALL_NEW_PRODUCER broadcast to the rest of the call room.
	callproducevalidatorsvc.NewService,
	wire.Bind(new(call.ProduceValidator), new(*callproducevalidatorsvc.Service)),

	callproducehandler.NewHandler,

	// CALL_CONSUME (inbound) — a participant subscribes to another's
	// producer. Single-emit (no broadcast); forwards the full Consume
	// response to the requesting socket.
	callconsumevalidatorsvc.NewService,
	wire.Bind(new(call.ConsumeValidator), new(*callconsumevalidatorsvc.Service)),

	callconsumehandler.NewHandler,

	// CALL_SET_PREFERRED_LAYERS (inbound) — cap preferred spatial /
	// optional temporal layer on an existing consumer. Thin forwarder
	// to MediaService.SetConsumerPreferredLayers; single-socket ack.
	callsetpreferredlayersvalidatorsvc.NewService,
	wire.Bind(new(call.SetPreferredLayersValidator), new(*callsetpreferredlayersvalidatorsvc.Service)),

	callsetpreferredlayershandler.NewHandler,

	// CALL_GET_PRODUCERS (inbound) — poll the room's existing producers
	// (mid-call joiners). Simplest call event: lookup + forward, no
	// broadcast, empty list is a valid success.
	callgetproducersvalidatorsvc.NewService,
	wire.Bind(new(call.GetProducersValidator), new(*callgetproducersvalidatorsvc.Service)),

	callgetproducershandler.NewHandler,

	// CALL_MUTE_TOGGLE (inbound) — mute OR unmute via muted bool.
	// Success: CALL_MUTE_TOGGLE_ACK to the sender; other members get
	// CALL_MUTED / CALL_UNMUTED.
	callmutetogglevalidatorsvc.NewService,
	wire.Bind(new(call.MuteToggleValidator), new(*callmutetogglevalidatorsvc.Service)),

	callmutetogglehandler.NewHandler,

	// CALL_STATUS (inbound) — read a call room's current state. Pure
	// gateway read (no media RPC): RequireCall + caller-OR-callee, then
	// a projection of the stored record back to the asking socket.
	callstatusvalidatorsvc.NewService,
	wire.Bind(new(call.CallStatusValidator), new(*callstatusvalidatorsvc.Service)),

	callstatushandler.NewHandler,

	// CALL_RECONNECTED (inbound) — a participant announces mid-call
	// reconnection. RequireCall + AllowsAccept, then fan-out
	// call:reconnected { callRoomId } to other call members
	// (sender device excluded via ListCallMembers).
	callreconnectedvalidatorsvc.NewService,
	wire.Bind(new(call.ReconnectedCallValidator), new(*callreconnectedvalidatorsvc.Service)),

	callreconnectedhandler.NewHandler,

	// CALL_LEAVED (inbound) — a participant leaves. chatType-
	// conditional: DIRECT ends the call (evict all sockets); GROUP
	// drops only the leaver. Parallel LeaveRoom gRPC + members SREM,
	// then broadcasts call:ended to the room.
	callleavedvalidatorsvc.NewService,
	wire.Bind(new(call.EndCallValidator), new(*callleavedvalidatorsvc.Service)),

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

	// UserDeviceCacheClient — gateway → signal-keys-service. Registered
	// in DI but currently has ZERO consumers; future feature handlers
	// will inject it. Reusable infrastructure only.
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
