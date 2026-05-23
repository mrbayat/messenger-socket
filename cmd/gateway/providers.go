package main

import (
	conversationupdatedhandler "socket-gateway-service/internal/application/messaging/conversationupdated"
	groupchateventshandler "socket-gateway-service/internal/application/messaging/groupchatevents"
	groupmembershipchangedhandler "socket-gateway-service/internal/application/messaging/groupmembershipchanged"
	outboxprocessorsvc "socket-gateway-service/internal/application/service/outboxprocessor"
	useraccountsettingshandler "socket-gateway-service/internal/application/messaging/useraccountsettings"
	userblockingeventshandler "socket-gateway-service/internal/application/messaging/userblockingevents"
	usercontactsupdatedhandler "socket-gateway-service/internal/application/messaging/usercontactsupdated"
	userpresencehandler "socket-gateway-service/internal/application/messaging/userpresence"
	"socket-gateway-service/internal/application/port"
	activechatsessionsvc "socket-gateway-service/internal/application/service/activechatsession"
	"socket-gateway-service/internal/infrastructure/config"
	socketioinfra "socket-gateway-service/internal/infrastructure/socketio"
	socketioadapter "socket-gateway-service/internal/infrastructure/socketio/adapter"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
	chatjoinhandler "socket-gateway-service/internal/interfaces/socketio/handler/chatjoin"
	chatleavehandler "socket-gateway-service/internal/interfaces/socketio/handler/chatleave"
	chattypingendhandler "socket-gateway-service/internal/interfaces/socketio/handler/chattypingend"
	chattypingstarthandler "socket-gateway-service/internal/interfaces/socketio/handler/chattypingstart"
	directmessageclearsynchandler "socket-gateway-service/internal/interfaces/socketio/handler/directmessageclearsync"
	directmessagedeletechatsynchandler "socket-gateway-service/internal/interfaces/socketio/handler/directmessagedeletechatsync"
	directmessagedeleteforeveryonesynchandler "socket-gateway-service/internal/interfaces/socketio/handler/directmessagedeleteforeveryonesync"
	directmessagedeleteformesynchandler "socket-gateway-service/internal/interfaces/socketio/handler/directmessagedeleteformesync"
	directmessagedeliveredackhandler "socket-gateway-service/internal/interfaces/socketio/handler/directmessagedeliveredack"
	directmessagesendhandler "socket-gateway-service/internal/interfaces/socketio/handler/directmessagesend"
	directmessageseenackhandler "socket-gateway-service/internal/interfaces/socketio/handler/directmessageseenack"
	userpresenceupdatehandler "socket-gateway-service/internal/interfaces/socketio/handler/userpresenceupdate"
	// TODO(cleanup): temporary IDENTIFY handler — remove this import,
	// the param, and the slice entry when the identify package is
	// deleted.
	identifyhandler "socket-gateway-service/internal/interfaces/socketio/identify"
	// TODO(cleanup): placeholder undelivered:event:list handler —
	// remove this import, the param, and the slice entry when the
	// undeliveredeventlist package is deleted (or when its body is
	// replaced by the real fetch, at which point the import and
	// registration stay; only the TODO comment is removed).
	undeliveredeventlisthandler "socket-gateway-service/internal/interfaces/socketio/undeliveredeventlist"
	"github.com/zishang520/socket.io/v2/socket"
)

// provideAdapterConstructor extracts the AdapterConstructor from the
// RedisAdapter wrapper. Wire needs it as the canonical type the Socket.IO
// server options accept.
func provideAdapterConstructor(a *socketioadapter.RedisAdapter) socket.AdapterConstructor {
	return a.Builder()
}

// provideSocketIOServer extracts the underlying *socket.Server from our
// wrapper so the Emitter constructor — which depends only on the library
// type — does not need to know about our wrapper.
func provideSocketIOServer(s *socketioinfra.Server) *socket.Server {
	return s.IO()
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
	dms *directmessagesendhandler.Handler,
	dmda *directmessagedeliveredackhandler.Handler,
	dmsa *directmessageseenackhandler.Handler,
	dmdfm *directmessagedeleteformesynchandler.Handler,
	dmdfe *directmessagedeleteforeveryonesynchandler.Handler,
	dmcs *directmessageclearsynchandler.Handler,
	dmdc *directmessagedeletechatsynchandler.Handler,
	upu *userpresenceupdatehandler.Handler,
	// TODO(cleanup): temporary IDENTIFY handler — remove when the
	// identify package is deleted.
	id *identifyhandler.Handler,
	// TODO(cleanup): placeholder undelivered:event:list handler —
	// remove the param + the slice entry when the package is
	// deleted (or keep when the placeholder body is replaced).
	uel *undeliveredeventlisthandler.Handler,
) []socketiohandler.Registrar {
	return []socketiohandler.Registrar{hb, cj, cl, cts, cte, dms, dmda, dmsa, dmdfm, dmdfe, dmcs, dmdc, upu, id, uel}
}

// provideActiveChatSessionTTL translates the infrastructure-side config
// value into the application-layer's typed TTL alias. The conversion
// keeps the application service free of any infrastructure import —
// the cmd composition root is the only place that knows both shapes.
func provideActiveChatSessionTTL(cfg config.ActiveChatSessionConfig) activechatsessionsvc.TTL {
	return activechatsessionsvc.TTL(cfg.TTL)
}

// provideOutboxProcessorConfig is the same shape: translate the
// infrastructure OutboxConfig into the application-layer Config so
// the outbox processor never imports the infrastructure config
// package. Field-for-field copy; the cmd composition root is the
// only place that knows both struct names.
func provideOutboxProcessorConfig(cfg config.OutboxConfig) outboxprocessorsvc.Config {
	return outboxprocessorsvc.Config{
		BatchSize:        cfg.BatchSize,
		PollInterval:     cfg.PollInterval,
		WorkerCount:      cfg.WorkerCount,
		PublishTimeout:   cfg.PublishTimeout,
		MaxAttempts:      cfg.MaxAttempts,
		CleanupInterval:  cfg.CleanupInterval,
		CleanupRetention: cfg.CleanupRetention,
		CleanupBatchSize: cfg.CleanupBatchSize,
	}
}

// provideTopicHandlers collects every Kafka topic handler so the
// ConsumerRunner can wire them in one pass. Adding a new Kafka
// consumer = add a parameter and append it to the slice; nothing
// else in the framework changes.
func provideTopicHandlers(
	uc *usercontactsupdatedhandler.Handler,
	ub *userblockingeventshandler.Handler,
	uas *useraccountsettingshandler.Handler,
	cu *conversationupdatedhandler.Handler,
	gmc *groupmembershipchangedhandler.Handler,
	gce *groupchateventshandler.Handler,
	up *userpresencehandler.Handler,
) []port.TopicHandler {
	return []port.TopicHandler{uc, ub, uas, cu, gmc, gce, up}
}
