//go:build wireinject

package main

import (
	"context"

	"github.com/google/wire"

	conversationupdatedhandler "github.com/matfa/api-gateway-websocket/internal/application/messaging/conversationupdated"
	directchateventshandler "github.com/matfa/api-gateway-websocket/internal/application/messaging/directchatevents"
	groupchateventshandler "github.com/matfa/api-gateway-websocket/internal/application/messaging/groupchatevents"
	groupmembershipchangedhandler "github.com/matfa/api-gateway-websocket/internal/application/messaging/groupmembershipchanged"
	useraccountsettingshandler "github.com/matfa/api-gateway-websocket/internal/application/messaging/useraccountsettings"
	userblockingeventshandler "github.com/matfa/api-gateway-websocket/internal/application/messaging/userblockingevents"
	usercontactsupdatedhandler "github.com/matfa/api-gateway-websocket/internal/application/messaging/usercontactsupdated"
	"github.com/matfa/api-gateway-websocket/internal/application/port"
	accountsvc "github.com/matfa/api-gateway-websocket/internal/application/service/account"
	activechatsessionsvc "github.com/matfa/api-gateway-websocket/internal/application/service/activechatsession"
	chatunreadsvc "github.com/matfa/api-gateway-websocket/internal/application/service/chatunread"
	directmessagedeliveredackvalidatorsvc "github.com/matfa/api-gateway-websocket/internal/application/service/directmessagedeliveredackvalidator"
	directmessagedeliverysvc "github.com/matfa/api-gateway-websocket/internal/application/service/directmessagedelivery"
	directmessageresponsesvc "github.com/matfa/api-gateway-websocket/internal/application/service/directmessageresponse"
	directmessagesendersyncsvc "github.com/matfa/api-gateway-websocket/internal/application/service/directmessagesendersync"
	directmessageseenackvalidatorsvc "github.com/matfa/api-gateway-websocket/internal/application/service/directmessageseenackvalidator"
	directmessageunreadsvc "github.com/matfa/api-gateway-websocket/internal/application/service/directmessageunread"
	directmessagevalidatorsvc "github.com/matfa/api-gateway-websocket/internal/application/service/directmessagevalidator"
	messageacktrackersvc "github.com/matfa/api-gateway-websocket/internal/application/service/messageacktracker"
	socketerrorsvc "github.com/matfa/api-gateway-websocket/internal/application/service/socketerror"
	"github.com/matfa/api-gateway-websocket/internal/application/socketsession"
	outboxprocessorsvc "github.com/matfa/api-gateway-websocket/internal/application/service/outboxprocessor"
	presenceresolversvc "github.com/matfa/api-gateway-websocket/internal/application/service/presenceresolver"
	privacypolicysvc "github.com/matfa/api-gateway-websocket/internal/application/service/privacypolicy"
	typingbroadcastersvc "github.com/matfa/api-gateway-websocket/internal/application/service/typingbroadcaster"
	userblocksvc "github.com/matfa/api-gateway-websocket/internal/application/service/userblock"
	usercontactsvc "github.com/matfa/api-gateway-websocket/internal/application/service/usercontact"
	usergroupssvc "github.com/matfa/api-gateway-websocket/internal/application/service/usergroups"
	userpresencesvc "github.com/matfa/api-gateway-websocket/internal/application/service/userpresence"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/directmessage"
	domainsocketio "github.com/matfa/api-gateway-websocket/internal/domain/socketio"

	chatjoinuc "github.com/matfa/api-gateway-websocket/internal/application/usecase/chatjoin"
	chatleaveuc "github.com/matfa/api-gateway-websocket/internal/application/usecase/chatleave"
	chattypingenduc "github.com/matfa/api-gateway-websocket/internal/application/usecase/chattypingend"
	chattypingstartuc "github.com/matfa/api-gateway-websocket/internal/application/usecase/chattypingstart"
	"github.com/matfa/api-gateway-websocket/internal/application/usecase/heartbeat"
	userpresenceupdateuc "github.com/matfa/api-gateway-websocket/internal/application/usecase/userpresenceupdate"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/async"
	cacheredis "github.com/matfa/api-gateway-websocket/internal/infrastructure/cache/redis"
	uuidinfra "github.com/matfa/api-gateway-websocket/internal/infrastructure/uuid"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
	groupchatclient "github.com/matfa/api-gateway-websocket/internal/infrastructure/grpc/client/group_chat"
	useraccountclient "github.com/matfa/api-gateway-websocket/internal/infrastructure/grpc/client/user_account"
	userpresenceclient "github.com/matfa/api-gateway-websocket/internal/infrastructure/grpc/client/user_presence"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/grpc/manager"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/messaging/kafka"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/persistence/postgres"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/socketio"
	socketioadapter "github.com/matfa/api-gateway-websocket/internal/infrastructure/socketio/adapter"
	socketioroom "github.com/matfa/api-gateway-websocket/internal/infrastructure/socketio/room"
	socketiohandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler"
	chatjoinhandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler/chatjoin"
	chatleavehandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler/chatleave"
	directmessagedeliveredackhandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler/directmessagedeliveredack"
	directmessageseenackhandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler/directmessageseenack"
	chattypingendhandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler/chattypingend"
	chattypingstarthandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler/chattypingstart"
	directmessagesendhandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler/directmessagesend"
	userpresenceupdatehandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler/userpresenceupdate"
	// TODO(cleanup): temporary IDENTIFY handler — remove with the identify package.
	identifyhandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/identify"
	// TODO(cleanup): placeholder undelivered:event:list handler —
	// remove with the undeliveredeventlist package.
	undeliveredeventlisthandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/undeliveredeventlist"
)

// configSet provides the root Config and pulls each sub-config out so
// individual adapters depend on just what they need (DIP).
var configSet = wire.NewSet(
	config.Load,
	config.AppCfg,
	config.PostgresCfg,
	config.RedisCfg,
	config.KafkaCfg,
	config.SocketIOCfg,
	config.GRPCCfg,
	config.AsyncRunnerCfg,
	config.ActiveChatSessionCfg,
	config.OutboxCfg,
)

// infraSet wires the Phase 1 adapters and binds them to their ports.
var infraSet = wire.NewSet(
	postgres.New,
	wire.Bind(new(port.Database), new(*postgres.Pool)),

	cacheredis.New,
	wire.Bind(new(port.Cache), new(*cacheredis.Client)),

	kafka.NewProducer,
	wire.Bind(new(port.EventPublisher), new(*kafka.Producer)),

	kafka.NewConsumer,
	wire.Bind(new(port.EventConsumer), new(*kafka.Consumer)),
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

	directmessageresponsesvc.NewDayBucketCalculator,
	wire.Bind(new(directmessage.BucketCalculator), new(*directmessageresponsesvc.DayBucketCalculator)),

	directmessageresponsesvc.NewService,
	wire.Bind(new(directmessage.DirectMessageSendResponseBuilder), new(*directmessageresponsesvc.Service)),

	socketerrorsvc.NewService,
	wire.Bind(new(domainsocketio.SocketErrorResponder), new(*socketerrorsvc.Service)),

	directmessagedeliverysvc.NewService,
	wire.Bind(new(directmessage.DirectMessageDeliveryDispatcher), new(*directmessagedeliverysvc.Service)),

	directmessageunreadsvc.NewService,
	wire.Bind(new(directmessage.UnreadProcessor), new(*directmessageunreadsvc.Service)),

	directmessagesendersyncsvc.NewService,
	wire.Bind(new(directmessage.SenderDeviceSyncDispatcher), new(*directmessagesendersyncsvc.Service)),

	directmessagesendhandler.NewHandler,

	directmessagedeliveredackvalidatorsvc.NewService,
	wire.Bind(new(directmessage.DirectMessageDeliveredAckValidator), new(*directmessagedeliveredackvalidatorsvc.Service)),

	messageacktrackersvc.NewService,
	wire.Bind(new(directmessage.MessageAckTracker), new(*messageacktrackersvc.Service)),

	directmessagedeliveredackhandler.NewHandler,

	directmessageseenackvalidatorsvc.NewService,
	wire.Bind(new(directmessage.DirectMessageSeenAckValidator), new(*directmessageseenackvalidatorsvc.Service)),

	directmessageseenackhandler.NewHandler,

	// TODO(cleanup): placeholder undelivered:event:list handler —
	// remove with the undeliveredeventlist package.
	undeliveredeventlisthandler.NewHandler,

	userpresenceupdateuc.NewService,
	wire.Bind(new(userpresenceupdateuc.UseCase), new(*userpresenceupdateuc.Service)),
	userpresenceupdatehandler.NewHandler,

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
)

// asyncSet wires the bounded worker pool that backs the AsyncRunner
// port. The use case depends only on the port; replacing the pool with
// a queue-backed runner later is one swap here.
var asyncSet = wire.NewSet(
	async.New,
	wire.Bind(new(port.AsyncRunner), new(*async.Runner)),
)

// outboxSet wires the transactional outbox stack: the pgx-backed
// repository, the dedicated idempotent SyncProducer (separate from
// the existing AsyncProducer because outbox needs per-message
// publish-confirms), the config adapter, and the Processor itself.
// Multi-instance safe via FOR UPDATE SKIP LOCKED — no coordination
// service added or referenced anywhere in this set.
var outboxSet = wire.NewSet(
	postgres.NewOutboxRepository,
	wire.Bind(new(port.OutboxRepository), new(*postgres.OutboxRepository)),

	kafka.NewSyncProducer,
	wire.Bind(new(port.OutboxPublisher), new(*kafka.SyncProducer)),

	provideOutboxProcessorConfig,
	outboxprocessorsvc.NewProcessor,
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
	directchateventshandler.NewHandler,
	groupmembershipchangedhandler.NewHandler,
	groupchateventshandler.NewHandler,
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

	// TODO(cleanup): temporary IDENTIFY handler — remove with the
	// identify package. Leaves the three socketsession.* providers
	// above intact.
	identifyhandler.NewHandler,
)

var appSet = wire.NewSet(wire.Struct(new(app), "*"))

func initializeApp(ctx context.Context) (*app, func(), error) {
	wire.Build(configSet, infraSet, gatewaySet, handlersSet, grpcSet, asyncSet, applicationServicesSet, kafkaConsumerSet, outboxSet, appSet)
	return nil, nil, nil
}
