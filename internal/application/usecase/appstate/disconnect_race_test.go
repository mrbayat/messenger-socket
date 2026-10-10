package appstate

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/application/usecase/disconnect"
	"socket-gateway-service/internal/domain/routing"
)

// gatedPublisher records subjects in publish order and holds the online
// publish until released, standing in for a slow NATS round trip.
type gatedPublisher struct {
	mu            sync.Mutex
	subjects      []string
	onlineEntered chan struct{}
	releaseOnline chan struct{}
}

func (p *gatedPublisher) Publish(_ context.Context, subject string, _ []byte) error {
	if subject == testOnlineSubject {
		close(p.onlineEntered)
		<-p.releaseOnline
	}
	p.mu.Lock()
	p.subjects = append(p.subjects, subject)
	p.mu.Unlock()
	return nil
}

type noopDeregistrar struct{}

func (noopDeregistrar) Handle(context.Context, routing.SocketID) {}

// KNOWN PRE-EXISTING BUG (not fixed): this test asserts the buggy order so
// that a fix makes it fail and must update it deliberately.
//
// The race exists with and without socket lanes: socket disconnect does
// not wait for an in-flight app:state handler. If the handler has already
// flipped session.Active when the disconnect cleanup runs, the cleanup
// publishes device-offline and the handler's device-online lands after it.
// See docs/socket-ordering.md §28 item 11 and §29.
func TestAppState_KnownBug_InFlightOnlineCanLandAfterDisconnectOffline(t *testing.T) {
	sessions := socketsession.NewSocketSessionStore()
	sessions.Set(testSocketID, socketsession.UserSessionData{
		UserID: testUserID, DeviceID: testDeviceID,
		Role:     socketsession.RoleUserWeb,
		Platform: socketsession.PlatformWeb,
	})
	pub := &gatedPublisher{onlineEntered: make(chan struct{}), releaseOnline: make(chan struct{})}
	appState := NewService(sessions, &stubDispatcher{}, &stubErrors{}, pub,
		DeviceOnlineSubject(testOnlineSubject), DeviceOfflineSubject(testOfflineSubj))
	cleanup := disconnect.NewService(sessions, noopDeregistrar{}, pub,
		disconnect.DeviceOfflineSubject(testOfflineSubj), nil)

	handled := make(chan error, 1)
	go func() {
		handled <- appState.Handle(context.Background(), testSocketID, Request{AppState: socketsession.AppStateForeground})
	}()
	select {
	case <-pub.onlineEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("app:state handler never reached the online publish")
	}

	// The registrar's "disconnect" hook: cleanup, then session delete.
	cleanup.Handle(testSocketID)
	sessions.Delete(testSocketID)

	close(pub.releaseOnline)
	require.NoError(t, <-handled)

	pub.mu.Lock()
	defer pub.mu.Unlock()
	require.Equal(t, []string{testOfflineSubj, testOnlineSubject}, pub.subjects,
		"the last presence event for a disconnected device is online")
}
