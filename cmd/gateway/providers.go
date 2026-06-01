package main

import (
	"fmt"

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
	activechatsessionsvc "socket-gateway-service/internal/application/service/activechatsession"
	directmessageclearsyncsvc "socket-gateway-service/internal/application/service/directmessageclearsync"
	directmessagedeletechatsyncsvc "socket-gateway-service/internal/application/service/directmessagedeletechatsync"
	directmessagedeleteforeveryonesyncsvc "socket-gateway-service/internal/application/service/directmessagedeleteforeveryonesync"
	directmessagedeleteformesyncsvc "socket-gateway-service/internal/application/service/directmessagedeleteformesync"
	directmessagedeliveredconfirmsvc "socket-gateway-service/internal/application/service/directmessagedeliveredconfirm"
	directmessageseensvc "socket-gateway-service/internal/application/service/directmessageseen"
	directmessagedeliverysvc "socket-gateway-service/internal/application/service/directmessagedelivery"
	directmessagesendersyncsvc "socket-gateway-service/internal/application/service/directmessagesendersync"
	editdirectmessagedeliverysvc "socket-gateway-service/internal/application/service/editdirectmessagedelivery"
	editdirectmessagesendersyncsvc "socket-gateway-service/internal/application/service/editdirectmessagesendersync"
	archivechatsyncsvc "socket-gateway-service/internal/application/service/archivechatsync"
	pinchatsyncsvc "socket-gateway-service/internal/application/service/pinchatsync"
	wireregistrysvc "socket-gateway-service/internal/application/service/wiretransformerregistry"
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
	devicesyncnexthandler "socket-gateway-service/internal/interfaces/socketio/handler/devicesyncnext"
	directmessagedeliveredackhandler "socket-gateway-service/internal/interfaces/socketio/handler/directmessagedeliveredack"
	getmydeviceshandler "socket-gateway-service/internal/interfaces/socketio/handler/getmydevices"
	getmyfulldeviceshandler "socket-gateway-service/internal/interfaces/socketio/handler/getmyfulldevices"
	getuserdeviceshandler "socket-gateway-service/internal/interfaces/socketio/handler/getuserdevices"
	directmessagesendhandler "socket-gateway-service/internal/interfaces/socketio/handler/directmessagesend"
	directmessageseenackhandler "socket-gateway-service/internal/interfaces/socketio/handler/directmessageseenack"
	editdirectmessagehandler "socket-gateway-service/internal/interfaces/socketio/handler/editdirectmessage"
	archivechatsynchandler "socket-gateway-service/internal/interfaces/socketio/handler/archivechatsync"
	pinchatsynchandler "socket-gateway-service/internal/interfaces/socketio/handler/pinchatsync"
	userpresenceupdatehandler "socket-gateway-service/internal/interfaces/socketio/handler/userpresenceupdate"
	// TODO(cleanup): temporary IDENTIFY handler — remove this import,
	// the param, and the slice entry when the identify package is
	// deleted.
	identifyhandler "socket-gateway-service/internal/interfaces/socketio/identify"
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
	edm *editdirectmessagehandler.Handler,
	pcs *pinchatsynchandler.Handler,
	acs *archivechatsynchandler.Handler,
	upu *userpresenceupdatehandler.Handler,
	dsn *devicesyncnexthandler.Handler,
	gmd *getmydeviceshandler.Handler,
	gud *getuserdeviceshandler.Handler,
	gmfd *getmyfulldeviceshandler.Handler,
	// TODO(cleanup): temporary IDENTIFY handler — remove when the
	// identify package is deleted.
	id *identifyhandler.Handler,
) []socketiohandler.Registrar {
	return []socketiohandler.Registrar{hb, cj, cl, cts, cte, dms, dmda, dmsa, dmdfm, dmdfe, dmcs, dmdc, edm, pcs, acs, upu, dsn, gmd, gud, gmfd, id}
}

// provideActiveChatSessionTTL translates the infrastructure-side config
// value into the application-layer's typed TTL alias. The conversion
// keeps the application service free of any infrastructure import —
// the cmd composition root is the only place that knows both shapes.
func provideActiveChatSessionTTL(cfg config.ActiveChatSessionConfig) activechatsessionsvc.TTL {
	return activechatsessionsvc.TTL(cfg.TTL)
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
		directmessagedeliveredconfirmsvc.WireMappings(),
		directmessageseensvc.WireMappings(),
		editdirectmessagedeliverysvc.WireMappings(),
		editdirectmessagesendersyncsvc.WireMappings(),
		directmessageclearsyncsvc.WireMappings(),
		directmessagedeletechatsyncsvc.WireMappings(),
		directmessagedeleteforeveryonesyncsvc.WireMappings(),
		directmessagedeleteformesyncsvc.WireMappings(),
		pinchatsyncsvc.WireMappings(),
		archivechatsyncsvc.WireMappings(),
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
	cu *conversationupdatedhandler.Handler,
	gmc *groupmembershipchangedhandler.Handler,
	gce *groupchateventshandler.Handler,
	up *userpresencehandler.Handler,
	des *deviceeventstorehandler.Handler,
	kbol *keybundleopklowhandler.Handler,
	udc *userdeviceschangedhandler.Handler,
	uslr *usersessionslogoutrequestedhandler.Handler,
	sn *sendnotificationconsumer.Consumer,
) []port.TopicHandler {
	return []port.TopicHandler{uc, ub, uas, cu, gmc, gce, up, des, kbol, udc, uslr, sn}
}
