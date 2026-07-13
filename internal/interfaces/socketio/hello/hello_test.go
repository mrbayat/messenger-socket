package hello

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	routinguc "socket-gateway-service/internal/application/routing/usecase"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/routing"
)

// fakeRegistrar records Register calls. There is no RoomJoiner on this
// path — if a future edit reintroduces room joins, this package's
// storeAndRegister (the only post-auth path) is where they'd appear,
// and these tests would still prove Register is the membership step.
type fakeRegistrar struct {
	mu    sync.Mutex
	calls []routinguc.RegisterParams
	err   error
}

func (f *fakeRegistrar) Handle(_ context.Context, p routinguc.RegisterParams) (routing.Session, error) {
	f.mu.Lock()
	f.calls = append(f.calls, p)
	err := f.err
	f.mu.Unlock()
	return routing.Session{}, err
}

func (f *fakeRegistrar) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func TestStoreAndRegister_CallsRegister_NoRooms(t *testing.T) {
	store := socketsession.NewSocketSessionStore()
	reg := &fakeRegistrar{}
	session := socketsession.UserSessionData{
		UserID:   "user-1",
		DeviceID: "device-1",
		Role:     socketsession.RoleUserWeb,
	}

	got := storeAndRegister(context.Background(), store, reg, "sock-1", session, time.Second, nil)
	if got != connectOK {
		t.Fatalf("result=%v, want connectOK", got)
	}
	if reg.callCount() != 1 {
		t.Fatalf("Register calls=%d, want 1 (room joins must not replace this)", reg.callCount())
	}
	c := reg.calls[0]
	if c.UserID != "user-1" || c.DeviceID != "device-1" || c.SocketID != "sock-1" {
		t.Fatalf("Register params=%+v", c)
	}
	if _, ok := store.Get("sock-1"); !ok {
		t.Fatal("session must remain stored on success")
	}
}

func TestStoreAndRegister_StaleClosesSession(t *testing.T) {
	store := socketsession.NewSocketSessionStore()
	reg := &fakeRegistrar{err: routinguc.ErrStaleRegistration}
	session := socketsession.UserSessionData{UserID: "u", DeviceID: "d", Role: socketsession.RoleUserWeb}

	got := storeAndRegister(context.Background(), store, reg, "sock-stale", session, time.Second, nil)
	if got != connectStale {
		t.Fatalf("result=%v, want connectStale", got)
	}
	if _, ok := store.Get("sock-stale"); ok {
		t.Fatal("stale registration must delete the stored session")
	}
}

func TestStoreAndRegister_SoftFailKeepsSession(t *testing.T) {
	origSleep, origNow := retrySleep, retryNow
	// Abort quickly: delete session after soft-fail so the background
	// retry exits on the disconnect check (avoids racing later tests).
	block := make(chan struct{})
	retrySleep = func(time.Duration) { <-block }
	defer func() {
		close(block)
		retrySleep, retryNow = origSleep, origNow
	}()

	store := socketsession.NewSocketSessionStore()
	reg := &fakeRegistrar{err: errors.New("registry down")}
	session := socketsession.UserSessionData{UserID: "u", DeviceID: "d", Role: socketsession.RoleUserWeb}

	got := storeAndRegister(context.Background(), store, reg, "sock-soft", session, time.Minute, nil)
	if got != connectSoftFail {
		t.Fatalf("result=%v, want connectSoftFail", got)
	}
	if _, ok := store.Get("sock-soft"); !ok {
		t.Fatal("soft fail must keep the socket session (stay connected)")
	}
	if reg.callCount() < 1 {
		t.Fatal("Register must have been attempted at least once")
	}
	store.Delete("sock-soft") // simulate disconnect → retry aborts
}

// recoveringRegistrar fails the first N Handle calls, then succeeds —
// simulating a transient registry outage that recovers without a client
// reconnect.
type recoveringRegistrar struct {
	mu        sync.Mutex
	failLeft  int
	calls     int
	succeeded chan struct{}
}

func (r *recoveringRegistrar) Handle(_ context.Context, _ routinguc.RegisterParams) (routing.Session, error) {
	r.mu.Lock()
	r.calls++
	left := r.failLeft
	if left > 0 {
		r.failLeft--
		r.mu.Unlock()
		return routing.Session{}, errors.New("registry temporarily unavailable")
	}
	r.mu.Unlock()
	select {
	case r.succeeded <- struct{}{}:
	default:
	}
	return routing.Session{}, nil
}

func TestSoftFail_BackgroundRetry_SucceedsWhenRegistryRecovers(t *testing.T) {
	origSleep, origNow := retrySleep, retryNow
	retrySleep = func(time.Duration) {} // no wall-clock wait between attempts
	retryNow = time.Now
	defer func() { retrySleep, retryNow = origSleep, origNow }()

	store := socketsession.NewSocketSessionStore()
	reg := &recoveringRegistrar{
		failLeft:  2, // initial Handle + first retry fail; second retry succeeds
		succeeded: make(chan struct{}, 1),
	}
	session := socketsession.UserSessionData{
		UserID:   "user-retry",
		DeviceID: "device-retry",
		Role:     socketsession.RoleUserWeb,
	}

	got := storeAndRegister(context.Background(), store, reg, "sock-retry", session, 2*time.Second, nil)
	if got != connectSoftFail {
		t.Fatalf("initial result=%v, want connectSoftFail", got)
	}

	select {
	case <-reg.succeeded:
		// registered via background retry — no client reconnect
	case <-time.After(2 * time.Second):
		t.Fatal("background register retry did not succeed after simulated registry recovery")
	}

	if _, ok := store.Get("sock-retry"); !ok {
		t.Fatal("session must still be stored (no reconnect / no stale wipe)")
	}
	reg.mu.Lock()
	calls := reg.calls
	reg.mu.Unlock()
	if calls < 3 {
		t.Fatalf("expected initial fail + retries until success, got calls=%d", calls)
	}
}

func TestSoftFail_BackgroundRetry_AbortsOnDisconnect(t *testing.T) {
	origSleep := retrySleep
	// Sleep long enough that we can delete the session mid-retry.
	block := make(chan struct{})
	retrySleep = func(time.Duration) { <-block }
	defer func() { retrySleep = origSleep }()

	store := socketsession.NewSocketSessionStore()
	reg := &fakeRegistrar{err: errors.New("down")}
	session := socketsession.UserSessionData{UserID: "u", DeviceID: "d", Role: socketsession.RoleUserWeb}

	_ = storeAndRegister(context.Background(), store, reg, "sock-gone", session, time.Minute, nil)
	store.Delete("sock-gone") // disconnect before first retry wake
	close(block)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if reg.callCount() == 1 {
			return // only the initial attempt; retry aborted
		}
		time.Sleep(10 * time.Millisecond)
	}
	if reg.callCount() != 1 {
		t.Fatalf("retry must abort after disconnect; calls=%d want 1", reg.callCount())
	}
}
