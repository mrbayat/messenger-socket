package disconnect

import (
	"context"
	"sync"
	"testing"

	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/presence"
	"socket-gateway-service/internal/domain/routing"
)

type recordingDeregister struct {
	mu    sync.Mutex
	calls []routing.SocketID
}

func (r *recordingDeregister) Handle(_ context.Context, socketID routing.SocketID) {
	r.mu.Lock()
	r.calls = append(r.calls, socketID)
	r.mu.Unlock()
}

type noopAsync struct{}

func (noopAsync) Run(func(context.Context)) {}

type noopOnline struct{}

func (noopOnline) AddDevice(context.Context, string, string) error    { return nil }
func (noopOnline) RemoveDevice(context.Context, string, string) error { return nil }
func (noopOnline) GetDevices(context.Context, string) ([]string, error) {
	return nil, nil
}
func (noopOnline) IsOnline(context.Context, string) (bool, error)     { return false, nil }
func (noopOnline) CountDevices(context.Context, string) (int64, error) { return 0, nil }

type noopAdmin struct{}

func (noopAdmin) Track(context.Context, string, string) error { return nil }
func (noopAdmin) Untrack(context.Context, string) error       { return nil }
func (noopAdmin) GetPrimaryDevice(context.Context, string) (string, bool, error) {
	return "", false, nil
}

type noopPresence struct{}

func (noopPresence) DeviceOnline(context.Context, presence.DeviceOnlineRequest) (presence.DeviceOnlineResponse, error) {
	return presence.DeviceOnlineResponse{}, nil
}
func (noopPresence) DeviceHeartbeat(context.Context, presence.DeviceHeartbeatRequest) (presence.DeviceHeartbeatResponse, error) {
	return presence.DeviceHeartbeatResponse{}, nil
}
func (noopPresence) DeviceOffline(context.Context, presence.DeviceOfflineRequest) (presence.DeviceOfflineResponse, error) {
	return presence.DeviceOfflineResponse{}, nil
}
func (noopPresence) IsUserOnline(context.Context, presence.IsUserOnlineRequest) (presence.IsUserOnlineResponse, error) {
	return presence.IsUserOnlineResponse{}, nil
}

func TestHandle_CallsDeregister_NoRoomLeave(t *testing.T) {
	store := socketsession.NewSocketSessionStore()
	store.Set("sock-1", socketsession.UserSessionData{
		UserID:   "user-1",
		DeviceID: "device-1",
		Role:     socketsession.RoleUserWeb, // not mobile → admin Untrack skipped
	})
	dereg := &recordingDeregister{}
	svc := NewService(store, dereg, noopAsync{}, noopPresence{}, nil, noopOnline{}, noopAdmin{})

	svc.Handle("sock-1")

	dereg.mu.Lock()
	defer dereg.mu.Unlock()
	if len(dereg.calls) != 1 || dereg.calls[0] != "sock-1" {
		t.Fatalf("Deregister calls=%v, want exactly [sock-1] (room Leave must not replace this)", dereg.calls)
	}
}

func TestHandle_MissingSession_NoDeregister(t *testing.T) {
	dereg := &recordingDeregister{}
	svc := NewService(socketsession.NewSocketSessionStore(), dereg, noopAsync{}, noopPresence{}, nil, noopOnline{}, noopAdmin{})
	svc.Handle("unknown")
	if len(dereg.calls) != 0 {
		t.Fatalf("unauthenticated disconnect must not Deregister, got %v", dereg.calls)
	}
}
