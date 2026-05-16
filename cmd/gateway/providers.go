package main

import (
	conversationupdatedhandler "github.com/matfa/api-gateway-websocket/internal/application/messaging/conversationupdated"
	directchateventshandler "github.com/matfa/api-gateway-websocket/internal/application/messaging/directchatevents"
	groupchateventshandler "github.com/matfa/api-gateway-websocket/internal/application/messaging/groupchatevents"
	groupmembershipchangedhandler "github.com/matfa/api-gateway-websocket/internal/application/messaging/groupmembershipchanged"
	outboxprocessorsvc "github.com/matfa/api-gateway-websocket/internal/application/service/outboxprocessor"
	useraccountsettingshandler "github.com/matfa/api-gateway-websocket/internal/application/messaging/useraccountsettings"
	userblockingeventshandler "github.com/matfa/api-gateway-websocket/internal/application/messaging/userblockingevents"
	usercontactsupdatedhandler "github.com/matfa/api-gateway-websocket/internal/application/messaging/usercontactsupdated"
	"github.com/matfa/api-gateway-websocket/internal/application/port"
	activechatsessionsvc "github.com/matfa/api-gateway-websocket/internal/application/service/activechatsession"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
	socketioinfra "github.com/matfa/api-gateway-websocket/internal/infrastructure/socketio"
	socketioadapter "github.com/matfa/api-gateway-websocket/internal/infrastructure/socketio/adapter"
	socketiohandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler"
	chatjoinhandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler/chatjoin"
	chatleavehandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler/chatleave"
	chattypingendhandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler/chattypingend"
	chattypingstarthandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler/chattypingstart"
	directmessagedeliveredackhandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler/directmessagedeliveredack"
	directmessagesendhandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler/directmessagesend"
	directmessageseenackhandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler/directmessageseenack"
	userpresenceupdatehandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler/userpresenceupdate"
	// TODO(cleanup): temporary IDENTIFY handler — remove this import,
	// the param, and the slice entry when the identify package is
	// deleted.
	identifyhandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/identify"
	// TODO(cleanup): placeholder undelivered:event:list handler —
	// remove this import, the param, and the slice entry when the
	// undeliveredeventlist package is deleted (or when its body is
	// replaced by the real fetch, at which point the import and
	// registration stay; only the TODO comment is removed).
	undeliveredeventlisthandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/undeliveredeventlist"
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
	upu *userpresenceupdatehandler.Handler,
	// TODO(cleanup): temporary IDENTIFY handler — remove when the
	// identify package is deleted.
	id *identifyhandler.Handler,
	// TODO(cleanup): placeholder undelivered:event:list handler —
	// remove the param + the slice entry when the package is
	// deleted (or keep when the placeholder body is replaced).
	uel *undeliveredeventlisthandler.Handler,
) []socketiohandler.Registrar {
	return []socketiohandler.Registrar{hb, cj, cl, cts, cte, dms, dmda, dmsa, upu, id, uel}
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
	dce *directchateventshandler.Handler,
	gmc *groupmembershipchangedhandler.Handler,
	gce *groupchateventshandler.Handler,
) []port.TopicHandler {
	return []port.TopicHandler{uc, ub, uas, cu, dce, gmc, gce}
}
