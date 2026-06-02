//go:build wireinject

package main

import (
	"context"

	"github.com/google/wire"

	conversationupdatedhandler "socket-gateway-service/internal/application/messaging/conversationupdated"
	deviceeventstorehandler "socket-gateway-service/internal/application/messaging/deviceeventstore"
	groupchateventshandler "socket-gateway-service/internal/application/messaging/groupchatevents"
	groupmembershipchangedhandler "socket-gateway-service/internal/application/messaging/groupmembershipchanged"
	keybundleopklowhandler "socket-gateway-service/internal/application/messaging/keybundleopklow"
	useraccountsettingshandler "socket-gateway-service/internal/application/messaging/useraccountsettings"
	userdeviceschangedhandler "socket-gateway-service/internal/application/messaging/userdeviceschanged"
	usersessionslogoutrequestedhandler "socket-gateway-service/internal/application/messaging/usersessionslogoutrequested"
	sendnotificationconsumer "socket-gateway-service/internal/application/messaging/sendnotification"
	userblockingeventshandler "socket-gateway-service/internal/application/messaging/userblockingevents"
	usercontactsupdatedhandler "socket-gateway-service/internal/application/messaging/usercontactsupdated"
	userpresencehandler "socket-gateway-service/internal/application/messaging/userpresence"
	"socket-gateway-service/internal/application/port"
	accountsvc "socket-gateway-service/internal/application/service/account"
	activechatsessionsvc "socket-gateway-service/internal/application/service/activechatsession"
	chatunreadsvc "socket-gateway-service/internal/application/service/chatunread"
	directmessageclearsyncsvc "socket-gateway-service/internal/application/service/directmessageclearsync"
	directmessageclearsyncvalidatorsvc "socket-gateway-service/internal/application/service/directmessageclearsyncvalidator"
	directmessagedeletechatsyncsvc "socket-gateway-service/internal/application/service/directmessagedeletechatsync"
	directmessagedeletechatsyncvalidatorsvc "socket-gateway-service/internal/application/service/directmessagedeletechatsyncvalidator"
	directmessagedeleteforeveryonesyncsvc "socket-gateway-service/internal/application/service/directmessagedeleteforeveryonesync"
	directmessagedeleteforeveryonesyncvalidatorsvc "socket-gateway-service/internal/application/service/directmessagedeleteforeveryonesyncvalidator"
	directmessagedeliveredconfirmsvc "socket-gateway-service/internal/application/service/directmessagedeliveredconfirm"
	directmessageseensvc "socket-gateway-service/internal/application/service/directmessageseen"
	directmessagenotificationsvc "socket-gateway-service/internal/application/service/directmessagenotification"
	devicecheckpointsvc "socket-gateway-service/internal/application/service/devicecheckpoint"
	deviceeventstorepublishersvc "socket-gateway-service/internal/application/service/deviceeventstorepublisher"
	devicereplaysvc "socket-gateway-service/internal/application/service/devicereplay"
	devicesyncsvc "socket-gateway-service/internal/application/service/devicesync"
	devicesyncsessionsvc "socket-gateway-service/internal/application/service/devicesyncsession"
	devicechatsvc "socket-gateway-service/internal/application/service/devicechat"
	devicemessagesvc "socket-gateway-service/internal/application/service/devicemessage"
	devicesequencesvc "socket-gateway-service/internal/application/service/devicesequence"
	eventdispatchersvc "socket-gateway-service/internal/application/service/eventdispatcher"
	directmessagedeleteformesyncsvc "socket-gateway-service/internal/application/service/directmessagedeleteformesync"
	directmessagedeleteformesyncvalidatorsvc "socket-gateway-service/internal/application/service/directmessagedeleteformesyncvalidator"
	archivechatsyncsvc "socket-gateway-service/internal/application/service/archivechatsync"
	archivechatsyncvalidatorsvc "socket-gateway-service/internal/application/service/archivechatsyncvalidator"
	pinchatsyncsvc "socket-gateway-service/internal/application/service/pinchatsync"
	pinchatsyncvalidatorsvc "socket-gateway-service/internal/application/service/pinchatsyncvalidator"
	directmessagedeliveredackvalidatorsvc "socket-gateway-service/internal/application/service/directmessagedeliveredackvalidator"
	directmessagedeliverysvc "socket-gateway-service/internal/application/service/directmessagedelivery"
	directmessageresponsesvc "socket-gateway-service/internal/application/service/directmessageresponse"
	directmessagesendersyncsvc "socket-gateway-service/internal/application/service/directmessagesendersync"
	editdirectmessagedeliverysvc "socket-gateway-service/internal/application/service/editdirectmessagedelivery"
	editdirectmessagesendersyncsvc "socket-gateway-service/internal/application/service/editdirectmessagesendersync"
	editdirectmessagevalidatorsvc "socket-gateway-service/internal/application/service/editdirectmessagevalidator"
	directmessageseenackvalidatorsvc "socket-gateway-service/internal/application/service/directmessageseenackvalidator"
	directmessageunreadsvc "socket-gateway-service/internal/application/service/directmessageunread"
	directmessagevalidatorsvc "socket-gateway-service/internal/application/service/directmessagevalidator"
	messageacktrackersvc "socket-gateway-service/internal/application/service/messageacktracker"
	socketerrorsvc "socket-gateway-service/internal/application/service/socketerror"
	"socket-gateway-service/internal/application/socketsession"
	presenceresolversvc "socket-gateway-service/internal/application/service/presenceresolver"
	privacypolicysvc "socket-gateway-service/internal/application/service/privacypolicy"
	typingbroadcastersvc "socket-gateway-service/internal/application/service/typingbroadcaster"
	userblocksvc "socket-gateway-service/internal/application/service/userblock"
	usercachebootstrapsvc "socket-gateway-service/internal/application/service/usercachebootstrap"
	userdevicequerysvc "socket-gateway-service/internal/application/service/userdevicequery"
	useronlinedevicessvc "socket-gateway-service/internal/application/service/useronlinedevices"
	notificationdispatchersvc "socket-gateway-service/internal/application/service/notificationdispatcher"
	notificationhandlersvc "socket-gateway-service/internal/application/service/notificationhandler"
	notificationpublishersvc "socket-gateway-service/internal/application/service/notificationpublisher"
	pushprovider "socket-gateway-service/internal/infrastructure/notification/push"
	usercontactsvc "socket-gateway-service/internal/application/service/usercontact"
	usergroupssvc "socket-gateway-service/internal/application/service/usergroups"
	userpresencesvc "socket-gateway-service/internal/application/service/userpresence"
	"socket-gateway-service/internal/domain/chat/archivechat"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/chat/pinchat"
	devicecheckpointdomain "socket-gateway-service/internal/domain/devicecheckpoint"
	deviceeventstoredomain "socket-gateway-service/internal/domain/deviceeventstore"
	domainsocketio "socket-gateway-service/internal/domain/socketio"

	chatjoinuc "socket-gateway-service/internal/application/usecase/chatjoin"
	chatleaveuc "socket-gateway-service/internal/application/usecase/chatleave"
	chattypingenduc "socket-gateway-service/internal/application/usecase/chattypingend"
	chattypingstartuc "socket-gateway-service/internal/application/usecase/chattypingstart"
	disconnectuc "socket-gateway-service/internal/application/usecase/disconnect"
	"socket-gateway-service/internal/application/usecase/heartbeat"
	userpresenceupdateuc "socket-gateway-service/internal/application/usecase/userpresenceupdate"
	"socket-gateway-service/internal/infrastructure/async"
	cacheredis "socket-gateway-service/internal/infrastructure/cache/redis"
	cassandrainfra "socket-gateway-service/internal/infrastructure/cassandra"
	devicecheckpointrepo "socket-gateway-service/internal/infrastructure/cassandra/devicecheckpoint"
	deviceeventsrepo "socket-gateway-service/internal/infrastructure/cassandra/deviceevents"
	uuidinfra "socket-gateway-service/internal/infrastructure/uuid"
	"socket-gateway-service/internal/infrastructure/config"
	groupchatclient "socket-gateway-service/internal/infrastructure/grpc/client/group_chat"
	mediaclient "socket-gateway-service/internal/infrastructure/grpc/client/media"
	userdevicecacheclient "socket-gateway-service/internal/infrastructure/grpc/client/user_device_cache"
	useraccountclient "socket-gateway-service/internal/infrastructure/grpc/client/user_account"
	userpresenceclient "socket-gateway-service/internal/infrastructure/grpc/client/user_presence"
	"socket-gateway-service/internal/infrastructure/grpc/manager"
	"socket-gateway-service/internal/infrastructure/messaging/kafka"
	"socket-gateway-service/internal/infrastructure/socketio"
	socketioadapter "socket-gateway-service/internal/infrastructure/socketio/adapter"
	socketioroom "socket-gateway-service/internal/infrastructure/socketio/room"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
	chatjoinhandler "socket-gateway-service/internal/interfaces/socketio/handler/chatjoin"
	chatleavehandler "socket-gateway-service/internal/interfaces/socketio/handler/chatleave"
	directmessageclearsynchandler "socket-gateway-service/internal/interfaces/socketio/handler/directmessageclearsync"
	directmessagedeletechatsynchandler "socket-gateway-service/internal/interfaces/socketio/handler/directmessagedeletechatsync"
	directmessagedeleteforeveryonesynchandler "socket-gateway-service/internal/interfaces/socketio/handler/directmessagedeleteforeveryonesync"
	directmessagedeleteformesynchandler "socket-gateway-service/internal/interfaces/socketio/handler/directmessagedeleteformesync"
	directmessagedeliveredackhandler "socket-gateway-service/internal/interfaces/socketio/handler/directmessagedeliveredack"
	directmessageseenackhandler "socket-gateway-service/internal/interfaces/socketio/handler/directmessageseenack"
	devicesyncnexthandler "socket-gateway-service/internal/interfaces/socketio/handler/devicesyncnext"
	getmydeviceshandler "socket-gateway-service/internal/interfaces/socketio/handler/getmydevices"
	getmyfulldeviceshandler "socket-gateway-service/internal/interfaces/socketio/handler/getmyfulldevices"
	getuserdeviceshandler "socket-gateway-service/internal/interfaces/socketio/handler/getuserdevices"
	archivechatsynchandler "socket-gateway-service/internal/interfaces/socketio/handler/archivechatsync"
	pinchatsynchandler "socket-gateway-service/internal/interfaces/socketio/handler/pinchatsync"
	editdirectmessagehandler "socket-gateway-service/internal/interfaces/socketio/handler/editdirectmessage"
	chattypingendhandler "socket-gateway-service/internal/interfaces/socketio/handler/chattypingend"
	chattypingstarthandler "socket-gateway-service/internal/interfaces/socketio/handler/chattypingstart"
	directmessagesendhandler "socket-gateway-service/internal/interfaces/socketio/handler/directmessagesend"
	userpresenceupdatehandler "socket-gateway-service/internal/interfaces/socketio/handler/userpresenceupdate"
	// TODO(cleanup): temporary IDENTIFY handler — remove with the identify package.
	identifyhandler "socket-gateway-service/internal/interfaces/socketio/identify"
)

// configSet provides the root Config and pulls each sub-config out so
// individual adapters depend on just what they need (DIP).
var configSet = wire.NewSet(
	config.Load,
	config.AppCfg,
	config.RedisCfg,
	config.KafkaCfg,
	config.SocketIOCfg,
	config.GRPCCfg,
	config.AsyncRunnerCfg,
	config.ActiveChatSessionCfg,
	config.DeviceReplayCfg,
	config.CassandraCfg,
)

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

	cassandrainfra.New,

	deviceeventsrepo.NewRepository,
	wire.Bind(new(deviceeventstoredomain.Repository), new(*deviceeventsrepo.Repository)),

	devicecheckpointrepo.NewRepository,
	wire.Bind(new(devicecheckpointdomain.Repository), new(*devicecheckpointrepo.Repository)),
)

// gatewaySet wires the Phase 4 Socket.IO server, its Redis adapter,
// the Emitter port, and the RoomJoiner port that use cases depend on.
var gatewaySet = wire.NewSet(
	socketioadapter.New,
	provideAdapterConstructor,

	socketio.NewServer,
	provideSocketIOServer,

	socketio.NewEmitter,
	wire.Bind(new(port.Emitter), new(*socketio.Emitter)),

	socketio.NewDeviceEventEmitter,
	wire.Bind(new(port.DeviceEventEmitter), new(*socketio.DeviceEventEmitter)),

	socketioroom.New,
	wire.Bind(new(port.RoomJoiner), new(*socketioroom.Joiner)),
)

// handlersSet wires every per-event handler and aggregates them into a
// []Registrar that main installs after Wire builds the graph. Adding a
// new event = one use case constructor + one handler constructor +
// extending provideRegistrars to include it.
var handlersSet = wire.NewSet(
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

	directmessageresponsesvc.NewService,
	wire.Bind(new(directmessage.DirectMessageSendResponseBuilder), new(*directmessageresponsesvc.Service)),

	socketerrorsvc.NewService,
	wire.Bind(new(domainsocketio.SocketErrorResponder), new(*socketerrorsvc.Service)),

	directmessagedeliverysvc.NewService,
	wire.Bind(new(directmessage.DirectMessageDeliveryDispatcher), new(*directmessagedeliverysvc.Service)),

	directmessageunreadsvc.NewService,
	wire.Bind(new(directmessage.UnreadProcessor), new(*directmessageunreadsvc.Service)),

	// MessageNotificationProcessor — structural sibling of
	// UnreadProcessor. Triggers a chat:direct:new push
	// notification in DIRECT_MESSAGE_SEND's post-ack fanout when
	// the receiver is NOT active in the chat. First business
	// consumer of the notification-publisher infrastructure built
	// in the prior phase.
	directmessagenotificationsvc.NewService,
	wire.Bind(new(directmessage.MessageNotificationProcessor), new(*directmessagenotificationsvc.Service)),

	directmessagesendersyncsvc.NewService,
	wire.Bind(new(directmessage.SenderDeviceSyncDispatcher), new(*directmessagesendersyncsvc.Service)),

	directmessagesendhandler.NewHandler,

	directmessagedeliveredackvalidatorsvc.NewService,
	wire.Bind(new(directmessage.DirectMessageDeliveredAckValidator), new(*directmessagedeliveredackvalidatorsvc.Service)),

	messageacktrackersvc.NewService,
	wire.Bind(new(directmessage.MessageAckTracker), new(*messageacktrackersvc.Service)),

	// DIRECT_MESSAGE_DELIVERED_CONFIRM — first-delivery confirm to
	// the SENDER's devices via the substrate (replaces the legacy
	// inline UserPersonal broadcast). Same migration shape as
	// every other state-sync event (delete-for-me / clear / pin /
	// archive); the dispatcher injects the EventDispatcher + the
	// UserDeviceQueryService for sender-device resolution.
	directmessagedeliveredconfirmsvc.NewService,
	wire.Bind(new(directmessage.DirectMessageDeliveredConfirmDispatcher), new(*directmessagedeliveredconfirmsvc.Service)),

	directmessagedeliveredackhandler.NewHandler,

	directmessageseenackvalidatorsvc.NewService,
	wire.Bind(new(directmessage.DirectMessageSeenAckValidator), new(*directmessageseenackvalidatorsvc.Service)),

	// DIRECT_MESSAGE_SEEN — first-seen broadcast to the SENDER's
	// devices via the substrate (replaces the legacy inline
	// UserPersonal broadcast). Sibling of
	// DirectMessageDeliveredConfirmDispatcher; differs only in the
	// minimal wire payload (chatId + messageId, no userId/deviceId/
	// status — cross-platform spec asymmetry).
	directmessageseensvc.NewService,
	wire.Bind(new(directmessage.DirectMessageSeenDispatcher), new(*directmessageseensvc.Service)),

	directmessageseenackhandler.NewHandler,

	directmessagedeleteformesyncvalidatorsvc.NewService,
	wire.Bind(new(directmessage.DirectMessageDeleteForMeSyncValidator), new(*directmessagedeleteformesyncvalidatorsvc.Service)),

	directmessagedeleteformesyncsvc.NewService,
	wire.Bind(new(directmessage.DirectMessageDeleteForMeSyncDispatcher), new(*directmessagedeleteformesyncsvc.Service)),

	directmessagedeleteformesynchandler.NewHandler,

	directmessagedeleteforeveryonesyncvalidatorsvc.NewService,
	wire.Bind(new(directmessage.DirectMessageDeleteForEveryoneSyncValidator), new(*directmessagedeleteforeveryonesyncvalidatorsvc.Service)),

	directmessagedeleteforeveryonesyncsvc.NewService,
	wire.Bind(new(directmessage.DirectMessageDeleteForEveryoneSyncDispatcher), new(*directmessagedeleteforeveryonesyncsvc.Service)),

	directmessagedeleteforeveryonesynchandler.NewHandler,

	directmessageclearsyncvalidatorsvc.NewService,
	wire.Bind(new(directmessage.DirectMessageClearSyncValidator), new(*directmessageclearsyncvalidatorsvc.Service)),

	directmessageclearsyncsvc.NewService,
	wire.Bind(new(directmessage.DirectMessageClearSyncDispatcher), new(*directmessageclearsyncsvc.Service)),

	directmessageclearsynchandler.NewHandler,

	// PIN_CHAT_SYNC — structural twin of DIRECT_MESSAGE_CLEAR_SYNC.
	// Top-level array DTO, companion-only fanout via the substrate,
	// originating-device exclusion handler-side, per-event wire
	// transformer.
	pinchatsyncvalidatorsvc.NewService,
	wire.Bind(new(pinchat.PinChatSyncValidator), new(*pinchatsyncvalidatorsvc.Service)),

	pinchatsyncsvc.NewService,
	wire.Bind(new(pinchat.PinChatSyncDispatcher), new(*pinchatsyncsvc.Service)),

	pinchatsynchandler.NewHandler,

	// ARCHIVE_CHAT_SYNC — structural twin of PIN_CHAT_SYNC.
	// Same flow, same substrate integration, same wire shape —
	// only the semantic intent (archive vs pin) and the
	// internal/external identifiers differ.
	archivechatsyncvalidatorsvc.NewService,
	wire.Bind(new(archivechat.ArchiveChatSyncValidator), new(*archivechatsyncvalidatorsvc.Service)),

	archivechatsyncsvc.NewService,
	wire.Bind(new(archivechat.ArchiveChatSyncDispatcher), new(*archivechatsyncsvc.Service)),

	archivechatsynchandler.NewHandler,

	directmessagedeletechatsyncvalidatorsvc.NewService,
	wire.Bind(new(directmessage.DirectMessageDeleteChatSyncValidator), new(*directmessagedeletechatsyncvalidatorsvc.Service)),

	directmessagedeletechatsyncsvc.NewService,
	wire.Bind(new(directmessage.DirectMessageDeleteChatSyncDispatcher), new(*directmessagedeletechatsyncsvc.Service)),

	directmessagedeletechatsynchandler.NewHandler,

	// EDIT_DIRECT_MESSAGE — structural twin of DIRECT_MESSAGE_SEND.
	// Validator + two dispatchers (receiver delivery + sender-
	// companion sync); the handler runs the receiver fanout only
	// when the receiver hasn't blocked the sender, and the sender-
	// companion fanout always.
	editdirectmessagevalidatorsvc.NewService,
	wire.Bind(new(directmessage.EditDirectMessageValidator), new(*editdirectmessagevalidatorsvc.Service)),

	editdirectmessagedeliverysvc.NewService,
	wire.Bind(new(directmessage.EditDirectMessageDeliveryDispatcher), new(*editdirectmessagedeliverysvc.Service)),

	editdirectmessagesendersyncsvc.NewService,
	wire.Bind(new(directmessage.EditDirectMessageSenderSyncDispatcher), new(*editdirectmessagesendersyncsvc.Service)),

	editdirectmessagehandler.NewHandler,

	userpresenceupdateuc.NewService,
	wire.Bind(new(userpresenceupdateuc.UseCase), new(*userpresenceupdateuc.Service)),
	userpresenceupdatehandler.NewHandler,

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

	provideRegistrars,
)

// grpcSet wires the gRPC connection manager and every per-service
// client adapter. Adding a new gRPC service: append its New
// constructor and the matching wire.Bind for its port. Nothing else
// in this file needs to change.
var grpcSet = wire.NewSet(
	manager.New,

	userpresenceclient.New,
	wire.Bind(new(port.UserPresenceClient), new(*userpresenceclient.Client)),

	useraccountclient.New,
	wire.Bind(new(port.UserAccountClient), new(*useraccountclient.Client)),

	groupchatclient.New,
	wire.Bind(new(port.UserGroupsClient), new(*groupchatclient.Client)),

	mediaclient.New,
	wire.Bind(new(port.MediaClient), new(*mediaclient.Client)),

	// UserDeviceCacheClient — gateway → signal-keys-service. Registered
	// in DI but currently has ZERO consumers; future feature handlers
	// will inject it. Reusable infrastructure only.
	userdevicecacheclient.New,
	wire.Bind(new(port.UserDeviceCacheClient), new(*userdevicecacheclient.Client)),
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
	conversationupdatedhandler.NewHandler,
	groupmembershipchangedhandler.NewHandler,
	groupchateventshandler.NewHandler,
	userpresencehandler.NewHandler,
	deviceeventstorehandler.NewHandler,
	// EPHEMERAL low-OPK nudge consumer — emits via port.Emitter
	// to the target device's UserDevice room. Does NOT route
	// through the device-event substrate (no device_seq, no
	// Cassandra, no replay). See the package doc for the
	// load-bearing "ephemeral" rationale.
	keybundleopklowhandler.NewHandler,
	// EPHEMERAL device-list-changed nudge consumer — emits via
	// port.Emitter to the user's UserPersonal room (every
	// connected session of the user). Same no-substrate / no-DB /
	// no-Redis discipline as the low-OPK consumer; differs only in
	// target room (UserPersonal vs UserDevice) and event name.
	userdeviceschangedhandler.NewHandler,
	// EPHEMERAL session-logout nudge consumer — multi-device fanout
	// (one inbound event → N outbound emits, one per device in the
	// payload's devices array, each to room.UserDevice(userId,
	// deviceId)). Per-device EmitToRoom failures isolated inside
	// the handler — one device failing logs + continues to the
	// rest. Same no-substrate / no-DB / no-Redis / no-gRPC
	// discipline as the sibling ephemeral consumers.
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
	provideTopicHandlers,
	kafka.NewConsumerRunner,
)

// applicationServicesSet wires the reusable application-layer services
// (cache-first orchestrators that compose ports). Future consumers
// inject the interface; future services append a constructor + binding
// here.
var applicationServicesSet = wire.NewSet(
	accountsvc.NewService,
	wire.Bind(new(accountsvc.UserAccountService), new(*accountsvc.Service)),

	provideActiveChatSessionTTL,
	activechatsessionsvc.NewService,
	wire.Bind(new(activechatsessionsvc.ActiveChatSessionService), new(*activechatsessionsvc.Service)),

	chatunreadsvc.NewService,
	wire.Bind(new(chatunreadsvc.ChatUnreadService), new(*chatunreadsvc.Service)),

	userblocksvc.NewService,
	wire.Bind(new(userblocksvc.UserBlockService), new(*userblocksvc.Service)),

	userpresencesvc.NewService,
	wire.Bind(new(userpresencesvc.UserPresenceService), new(*userpresencesvc.Service)),

	usercontactsvc.NewService,
	wire.Bind(new(usercontactsvc.UserContactService), new(*usercontactsvc.Service)),

	privacypolicysvc.NewService,
	wire.Bind(new(privacypolicysvc.PrivacyPolicyService), new(*privacypolicysvc.Service)),

	presenceresolversvc.NewService,
	wire.Bind(new(presenceresolversvc.PresenceResolver), new(*presenceresolversvc.Service)),

	typingbroadcastersvc.NewService,
	wire.Bind(new(typingbroadcastersvc.TypingBroadcaster), new(*typingbroadcastersvc.Service)),

	usergroupssvc.NewService,
	wire.Bind(new(usergroupssvc.UserGroupsService), new(*usergroupssvc.Service)),

	// Phase 1 device-event substrate. See docs/device-events.md for
	// the architecture. Business services depend on the dispatcher;
	// the dispatcher depends on the sequence service + device-event
	// emitter port. No business consumers yet.
	//
	// Phase 2: the dispatcher also depends on the device-event-store
	// publisher (Kafka → Cassandra persistence path). The concrete
	// service is bound to the dispatcher's Publisher interface so
	// the dispatcher's constructor receives the right type.
	devicesequencesvc.NewService,
	deviceeventstorepublishersvc.NewService,
	wire.Bind(new(eventdispatchersvc.Publisher), new(*deviceeventstorepublishersvc.Service)),
	eventdispatchersvc.NewService,
	devicemessagesvc.NewService,
	devicechatsvc.NewService,

	// Phase 3 sync stack. Per-device runtime state +
	// Cassandra-page replay + IDENTIFY/DEVICE_SYNC_NEXT
	// orchestration. The wire-transformer registry is built by a
	// provider that aggregates each per-event wire.go's
	// WireMappings() so replay can reconstruct realtime wire
	// shapes from stored payloads.
	devicesyncsessionsvc.NewManager,
	provideWireTransformerRegistry,
	devicereplaysvc.NewService,
	devicesyncsvc.NewService,
	devicesyncnexthandler.NewHandler,

	// Disconnect-time checkpoint upsert. Reads the substrate's
	// current device_seq from Redis and writes one row to
	// device_seq_checkpoint. Called by the disconnect handler
	// asynchronously so Cassandra latency doesn't slow the
	// in-process socket teardown.
	devicecheckpointsvc.NewService,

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

	// UserOnlineDevicesService — gateway-owned Redis SET tracking
	// CURRENTLY-CONNECTED devices per user. Populated on
	// IDENTIFY (SADD), pruned on disconnect (SREM); ephemeral.
	// Distinct from userdevicequery.UserDeviceQueryService (which
	// reads the REGISTERED-devices HASH owned by signal-keys-
	// service). Two distinct keys + two distinct lifecycles; never
	// conflate. See useronlinedevices package + keys.UserOnlineDevices
	// for the contract details.
	useronlinedevicessvc.NewService,
	wire.Bind(new(useronlinedevicessvc.UserOnlineDevicesService), new(*useronlinedevicessvc.Service)),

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

	// Permanent socket-session primitives. Used today by the
	// temporary IDENTIFY (and HELLO) features; real auth will use
	// them unchanged when it lands.
	socketsession.NewSessionExtractor,
	socketsession.NewSocketSessionStore,
	socketsession.NewSessionReader,

	// Permanent authentication validator. Every protected event
	// flows through this via the s.Use(...) middleware in
	// socketiohandler.Install. Stateless; depends only on the
	// store + reader above.
	socketsession.NewSocketAuthValidator,

	// Permanent disconnect-cleanup handler. Reads the session,
	// leaves rooms, fires gRPC DeviceOffline. Bound to the
	// package's interface so the installer depends on the
	// abstraction (testable, swappable).
	disconnectuc.NewService,
	wire.Bind(new(disconnectuc.Handler), new(*disconnectuc.Service)),

	// TODO(cleanup): temporary IDENTIFY handler — remove with the
	// identify package. Leaves the three socketsession.* providers
	// above intact.
	identifyhandler.NewHandler,
)

var appSet = wire.NewSet(wire.Struct(new(app), "*"))

func initializeApp(ctx context.Context) (*app, func(), error) {
	wire.Build(configSet, infraSet, gatewaySet, handlersSet, grpcSet, asyncSet, applicationServicesSet, kafkaConsumerSet, appSet)
	return nil, nil, nil
}
