package hello

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	routinguc "socket-gateway-service/internal/application/routing/usecase"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/routing"
)

type stubStore struct {
	mu   sync.Mutex
	data map[string]socketsession.UserSessionData
}

func newStubStore() *stubStore {
	return &stubStore{data: make(map[string]socketsession.UserSessionData)}
}

func (s *stubStore) Set(socketID string, session socketsession.UserSessionData) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[socketID] = session
}
func (s *stubStore) Get(socketID string) (socketsession.UserSessionData, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[socketID]
	return v, ok
}
func (s *stubStore) Delete(socketID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.data, socketID)
}
func (s *stubStore) UpdateTokenExpireTime(socketID string, expire time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[socketID]
	if !ok {
		return false
	}
	v.TokenExpireTime = expire
	s.data[socketID] = v
	return true
}
func (s *stubStore) SetActive(socketID string, active bool) (bool, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[socketID]
	if !ok {
		return false, false
	}
	if v.Active == active {
		return false, true
	}
	v.Active = active
	s.data[socketID] = v
	return true, true
}

type stubRegistrar struct {
	fn    func(ctx context.Context, p routinguc.RegisterParams) (routing.Session, error)
	calls atomic.Int32
}

func (r *stubRegistrar) Handle(ctx context.Context, p routinguc.RegisterParams) (routing.Session, error) {
	r.calls.Add(1)
	if r.fn != nil {
		return r.fn(ctx, p)
	}
	return routing.Session{}, nil
}

func TestStoreAndRegister_Success_ReturnsOK(t *testing.T) {
	store := newStubStore()
	reg := &stubRegistrar{}
	session := socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"}

	result := storeAndRegister(context.Background(), store, reg, "sock-1", session, time.Second, nil)
	assert.Equal(t, connectOK, result)
	assert.Equal(t, int32(1), reg.calls.Load())
	got, ok := store.Get("sock-1")
	require.True(t, ok)
	assert.Equal(t, "u1", got.UserID)
}

func TestStoreAndRegister_Stale_DeletesSession(t *testing.T) {
	store := newStubStore()
	reg := &stubRegistrar{fn: func(context.Context, routinguc.RegisterParams) (routing.Session, error) {
		return routing.Session{}, routinguc.ErrStaleRegistration
	}}
	session := socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"}

	result := storeAndRegister(context.Background(), store, reg, "sock-1", session, time.Second, nil)
	assert.Equal(t, connectStale, result)
	_, ok := store.Get("sock-1")
	assert.False(t, ok)
}

func TestStoreAndRegister_SoftFail_SchedulesRetry(t *testing.T) {
	store := newStubStore()
	var attempts atomic.Int32
	reg := &stubRegistrar{fn: func(context.Context, routinguc.RegisterParams) (routing.Session, error) {
		n := attempts.Add(1)
		if n == 1 {
			return routing.Session{}, errors.New("transient")
		}
		return routing.Session{}, nil
	}}

	origSleep, origNow := retrySleep, retryNow
	t.Cleanup(func() {
		retrySleep = origSleep
		retryNow = origNow
	})

	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	var advance atomic.Int64
	retryNow = func() time.Time {
		return base.Add(time.Duration(advance.Load()) * time.Millisecond)
	}
	retrySleep = func(d time.Duration) {
		advance.Add(int64(d / time.Millisecond))
	}

	done := make(chan struct{})
	result := storeAndRegister(context.Background(), store, reg, "sock-1", socketsession.UserSessionData{
		UserID: "u1", DeviceID: "d1",
	}, 5*time.Second, func() { close(done) })
	assert.Equal(t, connectSoftFail, result)

	require.Eventually(t, func() bool {
		return attempts.Load() >= 2
	}, 2*time.Second, 10*time.Millisecond)
}

func TestRetryRegister_AbortsWhenSessionGone(t *testing.T) {
	store := newStubStore()
	reg := &stubRegistrar{fn: func(context.Context, routinguc.RegisterParams) (routing.Session, error) {
		t.Fatal("should not register after disconnect")
		return routing.Session{}, nil
	}}

	sleepCalls := 0
	retryRegister(context.Background(), store, reg, routinguc.RegisterParams{
		UserID: "u", DeviceID: "d", SocketID: "gone",
	}, time.Second, nil, func(time.Duration) { sleepCalls++ }, time.Now)

	assert.Equal(t, 0, sleepCalls)
	assert.Equal(t, int32(0), reg.calls.Load())
}

func TestRetryRegister_StaleCallsOnStaleHook(t *testing.T) {
	store := newStubStore()
	store.Set("sock", socketsession.UserSessionData{UserID: "u", DeviceID: "d"})
	reg := &stubRegistrar{fn: func(context.Context, routinguc.RegisterParams) (routing.Session, error) {
		return routing.Session{}, routinguc.ErrStaleRegistration
	}}

	staleCalled := false
	base := time.Date(2024, 6, 1, 0, 0, 0, 0, time.UTC)
	nowCalls := 0
	retryRegister(context.Background(), store, reg, routinguc.RegisterParams{
		UserID: "u", DeviceID: "d", SocketID: "sock",
	}, time.Minute, func() { staleCalled = true },
		func(time.Duration) {},
		func() time.Time {
			nowCalls++
			// Always before deadline
			return base
		},
	)

	assert.True(t, staleCalled)
	_, ok := store.Get("sock")
	assert.False(t, ok)
}
