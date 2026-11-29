// Package syncgroups binds the group:sync Socket.IO event:
// validates session + payload on lanes.Group, enforces per-socket
// concurrent sync limits without canceling prior streams, and runs each
// GMS SyncGroups server stream in a managed goroutine with timeout,
// disconnect cancellation, and panic recovery so lanes.Group and
// event_timeout are never blocked.
package syncgroups

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/matfagroup/otelkit/logkit"
	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/socketsession"
	syncgroupsuc "socket-gateway-service/internal/application/usecase/syncgroups"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/groupmessaging"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	"socket-gateway-service/internal/domain/validate"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// MaxSyncGroups is the distinct-group cap per group:sync request, wired
// from group_messaging.max_sync_groups.
type MaxSyncGroups int

// SyncStreamTimeout bounds one GMS SyncGroups server stream, wired from
// group_messaging.sync_stream_timeout.
type SyncStreamTimeout time.Duration

// MaxConcurrentSyncsPerSocket caps active group:sync streams on a single
// socket, wired from group_messaging.max_concurrent_syncs_per_socket.
type MaxConcurrentSyncsPerSocket int

type localCheckedEmitter interface {
	EmitLocalChecked(ctx context.Context, socketID string, payload any) (bool, error)
}

// Handler implements socketiohandler.Registrar for group:sync.
type Handler struct {
	sessions        socketsession.SocketSessionStore
	uc              syncgroupsuc.UseCase
	dispatch        dispatcher.Dispatcher
	errors          domainsocketio.SocketErrorResponder
	maxSyncGroups   int
	streamTimeout   time.Duration
	maxConcurrent   int
}

// NewHandler wires the handler from its dependencies and config caps.
func NewHandler(
	sessions socketsession.SocketSessionStore,
	uc syncgroupsuc.UseCase,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	maxSyncGroups MaxSyncGroups,
	streamTimeout SyncStreamTimeout,
	maxConcurrent MaxConcurrentSyncsPerSocket,
) *Handler {
	return &Handler{
		sessions:      sessions,
		uc:            uc,
		dispatch:      dispatch,
		errors:        errors,
		maxSyncGroups: int(maxSyncGroups),
		streamTimeout: time.Duration(streamTimeout),
		maxConcurrent: int(maxConcurrent),
	}
}

// Event returns the inbound Socket.IO event name.
func (Handler) Event() string { return event.GroupSync }

// Bind installs the group:sync listener and per-socket disconnect hooks on s.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	state := newSocketSyncState(h.maxConcurrent)

	s.On("disconnecting", func(...any) { state.close() })
	s.On("disconnect", func(...any) { state.close() })

	handleFn := func(ctx context.Context, sid string, args []any) error {
		return h.handle(ctx, sid, s.Connected, state, args)
	}
	wrapped := socketiohandler.WithErrorRecovery(handleFn, h.errors, h.Event())
	s.On(h.Event(), func(args ...any) {
		if session, ok := h.sessions.Get(socketID); ok && session.UserID != "" {
			_ = wskit.HandleInbound(context.Background(), h.Event(), func(ctx context.Context) error {
				return wrapped(ctx, socketID, args)
			}, wskit.WithConnectionID(socketID), wskit.WithUserID(session.UserID))
			return
		}
		_ = wskit.HandleInbound(context.Background(), h.Event(), func(ctx context.Context) error {
			return wrapped(ctx, socketID, args)
		}, wskit.WithConnectionID(socketID))
	})
}

func (h *Handler) handle(
	ctx context.Context,
	socketID string,
	isConnected func() bool,
	state *socketSyncState,
	args []any,
) error {
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}
	if session.UserID == "" || session.DeviceID == "" {
		slog.Warn("group-sync: malformed session (missing userId or deviceId)",
			"socket_id", socketID)
		_ = h.errors.EmitInternalError(ctx, socketID)
		return nil
	}

	payload, decodeOK := decode(args)
	if !decodeOK {
		slog.WarnContext(ctx, "bad request: invalid payload",
			slog.String("event", h.Event()),
			slog.String("socket_id", socketID),
			logkit.Component("socketio"),
		)
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}
	if err := payload.Validate(h.maxSyncGroups); err != nil {
		slog.WarnContext(ctx, "bad request: validation failed",
			slog.String("event", h.Event()),
			slog.String("socket_id", socketID),
			slog.Any("error", err),
			logkit.Component("socketio"),
		)
		reqID := strings.TrimSpace(payload.RequestID)
		if validate.UUIDv7("requestId", reqID) == nil {
			h.emitSyncError(state.connCtx, socketID, isConnected, reqID, groupmessaging.SyncErrBadRequest)
		} else {
			_ = h.errors.EmitBadRequest(ctx, socketID)
		}
		return nil
	}

	if state.connCtx.Err() != nil || !isConnected() {
		return nil
	}

	token, streamCtx, streamCancel, acquired, closed := state.acquire(h.streamTimeout)
	if closed {
		return nil
	}
	if !acquired {
		h.emitSyncError(state.connCtx, socketID, isConnected, payload.RequestID, groupmessaging.SyncErrTooManyConcurrentSyncs)
		return nil
	}

	cmd := syncgroupsuc.Command{
		UserID:    session.UserID,
		DeviceID:  session.DeviceID,
		RequestID: payload.RequestID,
		Groups:    payload.ToSyncCursors(),
	}
	go h.runSync(socketID, isConnected, state, token, streamCtx, streamCancel, cmd)
	return nil
}

func (h *Handler) runSync(
	socketID string,
	isConnected func() bool,
	state *socketSyncState,
	token uint64,
	streamCtx context.Context,
	streamCancel context.CancelFunc,
	cmd syncgroupsuc.Command,
) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("group-sync: panic recovered in stream goroutine",
				"socket_id", socketID,
				"request_id", cmd.RequestID,
				"panic", r,
				"stack", string(debug.Stack()))
			h.emitSyncError(state.connCtx, socketID, isConnected, cmd.RequestID, groupmessaging.SyncErrInternalError)
		}
		streamCancel()
		state.release(token)
	}()

	emitter := &socketSyncEmitter{
		handler:     h,
		socketID:    socketID,
		connCtx:     state.connCtx,
		isConnected: isConnected,
	}
	if err := h.uc.Execute(streamCtx, cmd, emitter); err != nil && !errors.Is(err, context.Canceled) {
		slog.Warn("group-sync: stream ended with error",
			"socket_id", socketID,
			"request_id", cmd.RequestID,
			"err", err)
	}
}

func (h *Handler) emitSyncError(
	connCtx context.Context,
	socketID string,
	isConnected func() bool,
	requestID, code string,
) {
	if connCtx.Err() != nil || !isConnected() {
		return
	}
	msg := response.Error(event.GroupSyncError, groupmessaging.SyncErrorData{
		RequestID: requestID,
		Code:      code,
	})
	if _, err := h.emitLocal(connCtx, socketID, msg); err != nil {
		slog.Warn("group-sync: error emit failed",
			"socket_id", socketID,
			"request_id", requestID,
			"code", code,
			"err", err)
	}
}

func (h *Handler) emitLocal(ctx context.Context, socketID string, payload any) (bool, error) {
	if checked, ok := h.dispatch.(localCheckedEmitter); ok {
		return checked.EmitLocalChecked(ctx, socketID, payload)
	}
	if err := h.dispatch.EmitLocal(ctx, socketID, payload); err != nil {
		return false, err
	}
	return true, nil
}

type socketSyncEmitter struct {
	handler     *Handler
	socketID    string
	connCtx     context.Context
	isConnected func() bool
}

func (e *socketSyncEmitter) EmitStarted(_ context.Context, data groupmessaging.SyncStartedData) (bool, error) {
	if e.connCtx.Err() != nil || !e.isConnected() {
		return false, nil
	}
	return e.handler.emitLocal(e.connCtx, e.socketID, response.Success(event.GroupSyncStarted, data))
}

func (e *socketSyncEmitter) EmitSenderKeys(_ context.Context, data groupmessaging.SyncSenderKeysData) (bool, error) {
	if e.connCtx.Err() != nil || !e.isConnected() {
		return false, nil
	}
	return e.handler.emitLocal(e.connCtx, e.socketID, response.Success(event.GroupSyncSenderKeys, data))
}

func (e *socketSyncEmitter) EmitBatch(_ context.Context, data groupmessaging.SyncBatchData) (bool, error) {
	if e.connCtx.Err() != nil || !e.isConnected() {
		return false, nil
	}
	return e.handler.emitLocal(e.connCtx, e.socketID, response.Success(event.GroupSyncBatch, data))
}

func (e *socketSyncEmitter) EmitDone(_ context.Context, data groupmessaging.SyncDoneData) error {
	if e.connCtx.Err() != nil || !e.isConnected() {
		return nil
	}
	_, err := e.handler.emitLocal(e.connCtx, e.socketID, response.Success(event.GroupSyncDone, data))
	return err
}

func (e *socketSyncEmitter) EmitError(_ context.Context, data groupmessaging.SyncErrorData) error {
	e.handler.emitSyncError(e.connCtx, e.socketID, e.isConnected, data.RequestID, data.Code)
	return nil
}

// socketSyncState tracks active sync streams for a single Socket.IO
// connection. Safe for concurrent access from the socket lane and
// stream goroutines.
type socketSyncState struct {
	connCtx       context.Context
	connCancel    context.CancelFunc
	maxConcurrent int

	mu     sync.Mutex
	closed bool
	nextID uint64
	active map[uint64]context.CancelFunc
}

func newSocketSyncState(maxConcurrent int) *socketSyncState {
	ctx, cancel := context.WithCancel(context.Background())
	return &socketSyncState{
		connCtx:       ctx,
		connCancel:    cancel,
		maxConcurrent: maxConcurrent,
		active:        make(map[uint64]context.CancelFunc),
	}
}

func (s *socketSyncState) acquire(timeout time.Duration) (uint64, context.Context, context.CancelFunc, bool, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return 0, nil, nil, false, true
	}
	if s.maxConcurrent <= 0 || len(s.active) >= s.maxConcurrent {
		return 0, nil, nil, false, false
	}
	s.nextID++
	token := s.nextID
	streamCtx, streamCancel := context.WithTimeout(s.connCtx, timeout)
	s.active[token] = streamCancel
	return token, streamCtx, streamCancel, true, false
}

func (s *socketSyncState) release(token uint64) {
	s.mu.Lock()
	delete(s.active, token)
	s.mu.Unlock()
}

func (s *socketSyncState) activeCount() int {
	s.mu.Lock()
	n := len(s.active)
	s.mu.Unlock()
	return n
}

func (s *socketSyncState) close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	cancels := make([]context.CancelFunc, 0, len(s.active))
	for _, cancel := range s.active {
		cancels = append(cancels, cancel)
	}
	clear(s.active)
	s.mu.Unlock()

	s.connCancel()
	for _, cancel := range cancels {
		cancel()
	}
}

func decode(args []any) (groupmessaging.SyncPayload, bool) {
	var p groupmessaging.SyncPayload
	if len(args) == 0 || args[0] == nil {
		return p, false
	}
	switch v := args[0].(type) {
	case string:
		if v == "" {
			return p, false
		}
		if err := json.Unmarshal([]byte(v), &p); err != nil {
			return p, false
		}
		return p, true
	case []byte:
		if len(v) == 0 {
			return p, false
		}
		if err := json.Unmarshal(v, &p); err != nil {
			return p, false
		}
		return p, true
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return p, false
		}
		if err := json.Unmarshal(raw, &p); err != nil {
			return p, false
		}
		return p, true
	}
}
