package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/infrastructure/config"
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
	identifyhandler "socket-gateway-service/internal/interfaces/socketio/identify"
)

func testRateLimitConfig() config.RateLimitConfig {
	return config.RateLimitConfig{
		IPMultiplier:                  3,
		SendCapacity:                  10,
		SendRefillPerSec:              5,
		MutateCapacity:                5,
		MutateRefillPerSec:            1,
		SignalCapacity:                30,
		SignalRefillPerSec:            20,
		ReadCapacity:                  20,
		ReadRefillPerSec:              5,
		RoomCapacity:                  10,
		RoomRefillPerSec:              2,
		AuthCapacity:                  5,
		AuthRefillPerSec:              0.5,
		BootstrapCapacity:             30,
		BootstrapRefillPerSec:         5,
		BootstrapTransferCapacity:     200,
		BootstrapTransferRefillPerSec: 50,
		CallInitCapacity:              10,
		CallInitRefillPerSec:          3,
		CallSignalCapacity:            50,
		CallSignalRefillPerSec:        40,
	}
}

// productionRegistrars builds the exact registrar list wired in
// production; Event() needs no dependencies, so zero-value handlers do.
func productionRegistrars() []socketiohandler.Registrar {
	return provideRegistrars(
		&socketiohandler.HeartbeatHandler{},
		&chatjoinhandler.Handler{},
		&chatleavehandler.Handler{},
		&chattypingstarthandler.Handler{},
		&chattypingendhandler.Handler{},
		&callstarthandler.Handler{},
		&callrejecthandler.Handler{},
		&callringingacceptedhandler.Handler{},
		&callaccepthandler.Handler{},
		&calljoinwithwebrtchandler.Handler{},
		&callconnectwebrtchandler.Handler{},
		&callrestarticehandler.Handler{},
		&callproducehandler.Handler{},
		&callconsumehandler.Handler{},
		&callsetpreferredlayershandler.Handler{},
		&callgetproducershandler.Handler{},
		&callmutetogglehandler.Handler{},
		&callstatushandler.Handler{},
		&callreconnectedhandler.Handler{},
		&callleavedhandler.Handler{},
		&directmessagesendhandler.Handler{},
		&directmessagedeliveredackhandler.Handler{},
		&directmessageseenackhandler.Handler{},
		&directmessagedeleteformesynchandler.Handler{},
		&directmessagedeleteforeveryonesynchandler.Handler{},
		&directmessageclearsynchandler.Handler{},
		&directmessagedeletechatsynchandler.Handler{},
		&editdirectmessagehandler.Handler{},
		&pinchatmessagehandler.Handler{},
		&unpinchatmessagehandler.Handler{},
		&lockchathandler.Handler{},
		&unlockchathandler.Handler{},
		&pinchatsynchandler.Handler{},
		&archivechatsynchandler.Handler{},
		&chatfoldersynchandler.Handler{},
		&chatlockstatesynchandler.Handler{},
		&userpresenceupdatehandler.Handler{},
		&userpresencecontactshandler.Handler{},
		&appstatehandler.Handler{},
		&devicesyncnexthandler.Handler{},
		&getmydeviceshandler.Handler{},
		&getuserdeviceshandler.Handler{},
		&getmyfulldeviceshandler.Handler{},
		&groupchatjoinhandler.Handler{},
		&groupchatleavehandler.Handler{},
		&getgroupfencehandler.Handler{},
		&sendgroupmessagehandler.Handler{},
		&getsenderkeyshandler.Handler{},
		&putsenderkeyshandler.Handler{},
		&registergroupdevicehandler.Handler{},
		&getgroupdeviceshandler.Handler{},
		&deletegroupmessagehandler.Handler{},
		&hidegroupmessagehandler.Handler{},
		&editgroupmessagehandler.Handler{},
		&cleargroupmessageshandler.Handler{},
		&markgroupreadhandler.Handler{},
		&getgroupunreadhandler.Handler{},
		&listgroupmessageshandler.Handler{},
		&ackgroupmessagedeliveredhandler.Handler{},
		&ackgroupmessagereadhandler.Handler{},
		&getgroupmessageinfohandler.Handler{},
		&syncdevicerequestbootstraphandler.Handler{},
		&syncdevicebootstrapacceptedhandler.Handler{},
		&syncdevicebootstrapbatchhandler.Handler{},
		&syncdevicebootstrapsessioninfohandler.Handler{},
		&syncdevicebootstrapgetconversionshandler.Handler{},
		&syncdevicebootstrapcompletedhandler.Handler{},
		&identifyhandler.Handler{},
		&resumeaccesstokenhandler.Handler{},
	)
}

func TestRateLimitRegistry_EveryProductionEventIsLimited(t *testing.T) {
	registrars := productionRegistrars()
	reg, err := provideRateLimitRegistry(testRateLimitConfig(), registrars)
	require.NoError(t, err)

	for _, r := range registrars {
		rule, ok := reg.RuleFor(r.Event())
		assert.Truef(t, ok && rule.Valid(), "event %q has no active rate-limit rule", r.Event())
	}
}

func TestRateLimitRegistry_AppStateAndRingingAcceptedHaveRules(t *testing.T) {
	cfg := testRateLimitConfig()
	reg, err := provideRateLimitRegistry(cfg, nil)
	require.NoError(t, err)

	appState, ok := reg.RuleFor(event.AppState)
	require.True(t, ok)
	assert.Equal(t, cfg.SignalCapacity, appState.Capacity)
	assert.Equal(t, cfg.SignalRefillPerSec, appState.RefillPerSec)

	ringing, ok := reg.RuleFor(event.CallRingingAccepted)
	require.True(t, ok)
	assert.Equal(t, cfg.RoomCapacity, ringing.Capacity)
	assert.Equal(t, cfg.RoomRefillPerSec, ringing.RefillPerSec)
}

type unlimitedRegistrar struct{ event string }

func (u unlimitedRegistrar) Event() string     { return u.event }
func (unlimitedRegistrar) Bind(*socket.Socket) {}

func TestRateLimitRegistry_FailsStartupForEventWithoutRule(t *testing.T) {
	registrars := append(productionRegistrars(), unlimitedRegistrar{event: "new:unlimited:event"})

	reg, err := provideRateLimitRegistry(testRateLimitConfig(), registrars)
	require.Error(t, err)
	assert.Nil(t, reg)
	assert.Contains(t, err.Error(), "new:unlimited:event")
}
