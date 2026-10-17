# Per-Socket Ordered Event Lanes

Status: **implemented.** Part I (§1–§13, Decisions) is the approved Phase 1
analysis, kept as written; library line numbers there refer to upstream v2.5.0.
Part II (§14 onward) describes what was built, the test and benchmark results,
and the final report. §30 moves direct-chat delivered/seen receipts from
`chat` into a fifth lane, `receipt`; the sections it touched (§17–§19, §23,
§26.5–§26.6, §27, §28) describe the five-lane state.

Path prefixes used below (library sources are read from the Go module cache,
`$GOMODCACHE = ~/go/pkg/mod`):

| Prefix | Path |
|---|---|
| `sio/` | `$GOMODCACHE/github.com/zishang520/socket.io/v2@v2.5.0/socket/` |
| `eio/` | `$GOMODCACHE/github.com/zishang520/engine.io/v2@v2.5.0/` |
| `sioparser/` | `$GOMODCACHE/github.com/zishang520/socket.io-go-parser/v2@v2.5.0/parser/` |

Paths without a prefix are relative to this repository.

---

## 1. Library and exact version

| Module | Version | Evidence |
|---|---|---|
| `github.com/zishang520/socket.io/v2` | **v2.5.0** | `go.mod:19`, `go.sum` `h1:+KdZLbl4wWVzyI84RG+h21t8OY4ifz/Oo6qwgt9zHl8=` |
| `github.com/zishang520/engine.io/v2` | **v2.5.0** | `go.mod:18` |
| `github.com/zishang520/socket.io-go-parser/v2` | v2.5.0 (indirect) | `go.mod:80` |

Production transport is **websocket only**: `socketio.websocket_only: true` in
`config/config.local.yaml:55`, `config/config.develop.yaml:55`, `config/config.qa.yaml:55`,
applied at `internal/infrastructure/socketio/server.go:54`. Polling and the
polling→websocket upgrade are therefore not a production ordering concern.
Connection-state recovery is not enabled (`server.go:47-63` never sets it), so
`sio/socket.go:220-225` (missed-packet replay) is dead code here.

---

## 2. Full inbound packet path

| # | Step | Location | Goroutine |
|---|---|---|---|
| 1 | Websocket transport starts **one** reader goroutine per connection | `eio/transports/websocket.go:53` (`go w.message()`) | reader (R) |
| 2 | Serial read loop `NextReader()` → `onMessage` | `eio/transports/websocket.go:70-118` | R |
| 3 | `transport.OnData` → `DecodePacket` → `OnPacket` → `Emit("packet")` | `eio/transports/transport.go:182-190` | R |
| 4 | Engine socket's `"packet"` listener → `onPacket` | `eio/engine/socket.go:269-273`, `:281` | R |
| 5 | `MESSAGE` → `Emit("data")` | `eio/engine/socket.go:224-226` | R |
| 6 | Event emitter invokes listeners **synchronously, in a loop** | `eio/types/events.go:142-157` | R |
| 7 | `Client.ondata` (registered at `sio/client.go:74`) → `decoder.Add` | `sio/client.go:190-196` | R |
| 8 | Decoder emits `"decoded"` synchronously (incl. binary reconstruction) | `sioparser/decoder.go:41-116` (emits at `:94`, `:112`, `:116`) | R |
| 9 | `Client.ondecoded` resolves namespace → `Socket` | `sio/client.go:199-221` | R |
| 10 | **`go socket._onpacket(packet)`** — every non-CONNECT packet | **`sio/client.go:216`** | **new goroutine P per packet** |
| 11 | Packet-type switch: EVENT / BINARY_EVENT → `onevent`; ACK / BINARY_ACK → `onack`; DISCONNECT → `ondisconnect` | `sio/socket.go:534-548` | P |
| 12 | `onevent`: append ack callback (`s.ack(id)`) if `packet.Id != nil`, run `OnAny` listeners, `dispatch` | `sio/socket.go:553-564`, ack builder `:569-582` | P |
| 13 | `dispatch` → `s.run(event, final)` (middleware chain) | `sio/socket.go:753-768`, `run` at `:801-825` | P |
| 14 | Auth middleware (first `Use`) | `internal/interfaces/socketio/handler/registrar.go:194-271` | P |
| 15 | Rate-limit middleware (second `Use`) | `internal/interfaces/socketio/ratelimit/middleware.go:45-74` (attached `registrar.go:286`) | P |
| 16 | Final callback: **`go func(err)`** → `_onerror` or `EmitUntyped(event)` if still connected | **`sio/socket.go:756-766`** | **new goroutine L per event** |
| 17 | `protectListeners` wrapper → `WithErrorRecovery` → registrar's listener | `internal/interfaces/socketio/handler/panicguard.go:29-44`, `recovery.go:72-121` | L |
| 18 | Handler `Bind` closure → `wskit.HandleInbound(context.Background(), …)` → use case | e.g. `handler/directchat/directmessagesend/handler.go:124-133` | L |

CONNECT is handled synchronously on R (`sio/client.go:213-214` → `connect` →
`doConnect` `:120-130` → `namespace.Add`), but namespace middleware completion
hops to a goroutine: `sio/namespace.go:274-302` (`go func()` at `:275`) →
`_doConnect` `:348-364` → our `"connection"` listener (`registrar.go:124`).

**Conclusion (confirms the problem statement):** order is preserved on R up to
`sio/client.go:216` and lost there. Auth and rate limiting run concurrently for
every event, and the listener runs on a second goroutine.

---

## 3. Every `go` statement on or near the path

Library (exhaustive `rg '\bgo (func|ident\()'` over `sio/`, the parser, and the
engine path files):

| Location | What | Classification |
|---|---|---|
| `eio/transports/websocket.go:53` | `go w.message()` — one reader per connection | **Harmless** — it *is* the serial source of order. |
| `sio/client.go:216` | `go socket._onpacket(packet)` | **Breaks ordering** — the boundary to fix. |
| `sio/socket.go:756` | `go func(err)` around listener dispatch | **Breaks ordering** (second reorder point, listener vs. listener). |
| `sio/namespace.go:275` | `go func()` after namespace middleware on CONNECT | **Harmless for event order** (one-off per socket, before the socket is reachable via `c.nsps`). See §7 for a pre-existing connect race. |
| `eio/transports/websocket.go:128` | `go w.send(packets)` | **Harmless** — outbound write; serialized by `w.mu` (`:137`) and the writable flag. |
| `eio/transports/polling.go:219` | `go p.send(packets)` | **Harmless / unused** — polling disabled. |
| `eio/engine/socket.go:442` | `go s.writeBuffer.Clear()` | **Harmless** — close path. |
| `sioparser/*` | none | — |

Gateway code reached from the listener (handler-internal concurrency):

| Location | What | Classification |
|---|---|---|
| `internal/application/service/directmessagesendpersist/service.go:160,167` | receiver/companion emit fan-out | **Harmless** — joined by `wg.Wait()` (`:172`) before the handler returns. |
| `internal/interfaces/socketio/handler/call/*/handler.go` (`errgroup` in callstart `:248-257`, callaccept `:234-242`, callleaved `:209-220`, …) | parallel Redis/gRPC | **Harmless** — `g.Wait()` before return. |
| `internal/application/usecase/chatjoin/chat_join_usecase.go:164,168` | parallel reads | **Harmless** — `wg.Wait()` `:172`. |
| `internal/interfaces/socketio/identify/identify.go:421,436` | parallel reads | **Harmless** — `wg.Wait()`. |
| `chat_join_usecase.go:219`, `chatleave/chat_leave_usecase.go:97` | presence Subscribe / Unsubscribe via `AsyncRunner` | **Residual hazard, out of scope** — `AsyncRunner` is a 64-worker shared pool (`internal/infrastructure/async/runner.go:70`, `config.local.yaml:148`); JOIN→LEAVE subscribe/unsubscribe can still reorder after the lane. Fire-and-forget by design. |
| `directmessagenotification/processor.go:123`, `callincomingnotification/processor.go:120`, `callendednotification/processor.go:120` | push notifications via `AsyncRunner` | Harmless for ordering (best-effort side effects). |
| `internal/interfaces/socketio/hello/hello.go:142` | `go retryRegister(...)` on connect | Connect-time only, not on the event path. |

After the patch (§13) the audit target is: **zero uncontrolled `go` between
`sio/client.go` ondecoded and the lane worker**; the only goroutine is the lane
worker itself.

---

## 4. How `s.run` chains middleware

`sio/socket.go:801-825`: a plain recursive closure. `fns[i](event, next)`; `next(err)`
short-circuits to `fn(err)` on error, calls `fn(nil)` after the last middleware,
otherwise recurses into `run(i+1)`. There is **no goroutine, no timer and no
enforcement**:

- A middleware *may* call `next` later or from another goroutine (the library
  does not prevent it), and *may never* call it.
- **Our two middlewares always call `next` synchronously, exactly once, on every
  path:** auth — bypass `registrar.go:225`, valid `:239`, within-grace `:249`,
  over-grace `:260` (after `s.Disconnect(true)` `:259`), denied `:269`; panic path
  `:207-214` calls `proceed(errMiddlewarePanic)` only if `next` was not yet called.
  Rate limiter — empty `middleware.go:47`, allowed `:54`, rejected `:73`
  (`next(errRateLimited)` after the ACK reply).
- Edge case: if the rate limiter panics, the auth middleware's `recover`
  (`registrar.go:208`) sees `nextCalled == true` (set before `proceed` at
  `:203-206`) and does **not** call `proceed` again → the final callback never
  fires, but the stack unwinds and `run` returns.

**Consequence for completion detection:** once `dispatch` is synchronous (patch),
*"the synchronous call into the library returned"* is a complete and correct
completion signal for every current path (listener done, chain stopped, or
middleware panicked). Waiting for the final callback instead would hang until the
timeout on the panic edge case. The invariant "middleware must call `next`
synchronously" will be documented; the per-event timeout bounds any future
violation.

---

## 5. ACKs and the rate limiter's rejection shape

- **ACK callbacks are created** in `sio/socket.go:557-559` via `s.ack(id)`
  (`:569-582`, `sync.Once`-guarded, writes an `ACK` packet). The callback is
  appended as the **last** element of the event args.
- **Rate-limit rejection** (`internal/interfaces/socketio/ratelimit/middleware.go:58-73`):
  1. emits a client event `rate_limit_exceeded` with
     `{"event", "limited_by", "retry_after"}` (`:59-63`);
  2. if the last arg is a `socket.Ack`, replies
     `ack([]any{map[string]any{"error": "rate_limited", "retry_after": <int seconds>}}, nil)`
     (`:67-72`);
  3. `next(errRateLimited)` drops the event without disconnecting (`:73`).
- **Proposed overload ACK** (same shape):
  `ack([]any{map[string]any{"error": "overloaded", "retry_after": <int seconds>}}, nil)`.
- **Finding:** no gateway handler answers Socket.IO ACKs; the only ACK responder
  is the rate limiter (`rg 'socket\.Ack'` → `middleware.go:67` only). Handlers reply
  with `"message"`-channel envelopes (`dispatch.EmitLocal`, e.g.
  `directmessagesend/handler.go:244`). So for clients that do not use `emitWithAck`,
  an overload is **silent** unless we also emit a client event (open question Q4).
- There is **no existing ACK-shaped internal-error or timeout response.** The
  existing internal-error behaviour is the `INTERNAL_SERVER_ERROR` envelope on the
  `"message"` channel via `SocketErrorResponder.EmitInternalError`
  (`recovery.go:87`, `registrar.go:210`).
- **Incoming ACK packets** (client replies to server `emitWithAck`): the gateway
  never calls `EmitWithAck`/`Timeout` (`rg` → no hits outside NATS options), so
  `s.acks` is always empty and `onack` (`sio/socket.go:585-597`) is a no-op lookup.
  Keeping ACK on its current path creates **no ordering hazard**.

---

## 6. Context in handlers

- Listener signature is `events.Listener = func(...any)` — **no `context.Context`.**
- Every handler creates its own root context in `Bind`:
  `wskit.HandleInbound(context.Background(), …)` (≈80 sites across 45 handler files;
  e.g. `directmessagesend/handler.go:129`, `presence/appstate/handler.go:35`,
  `chat/chattypingstart/handler.go:40`, `call/callstart/handler.go:141,146`,
  `heartbeat_handler.go:34`). `protectListeners` also uses `context.Background()`
  (`panicguard.go:41`). Middleware: `registrar.go:231` (auth), `middleware.go:52`
  (rate limiter).
- `wskit.HandleInbound` only starts a span on the given ctx
  (`$GOMODCACHE/github.com/matfagroup/otelkit@v1.1.0/wskit/span.go:39-48`).
- Downstream clients **do** derive per-call deadlines from the caller ctx
  (`context.WithTimeout(ctx, c.timeout.Timeout)`, e.g.
  `internal/infrastructure/grpc/client/media/client.go:58-62`; same pattern in every
  `internal/infrastructure/grpc/client/*`), and the rate-limit store bounds Redis at
  `l2_timeout` (`internal/infrastructure/ratelimit/redis_store.go:88-90`, 50 ms).
- **Therefore, without touching handler `Bind` code, a lane timeout cannot cancel
  handler work; the worker can only stop waiting.** A real cancellation needs
  the lane ctx to replace `context.Background()` in each `Bind` (mechanical, but
  45 files) — open question Q2.

---

## 7. Socket lifecycle

- **Connect:** `sio/client.go:213-214` → `namespace.Add` (`sio/namespace.go:267-303`)
  → goroutine (`:275`) → `_doConnect` (`:348-364`): `socket._onconnect()` writes the
  CONNECT packet to the client (`sio/socket.go:509-531`), **then** `fn(socket)`
  stores it in `c.nsps` (`sio/client.go:122-129`), **then** emits `"connection"`
  → our installer (`registrar.go:124-402`): `hello.OnConnect` (`:164`, may
  disconnect), auth `Use` (`:194`), rate-limit `Use` (`:286`), `"disconnect"`
  listener (`:306`), `Bind` + `protectListeners` (`:342-350`), `OnAny` (`:358`).
- **Pre-existing race (reported, not in scope):** the CONNECT packet is written
  before `c.nsps.Store`. A fast client event arriving in between hits
  `sio/client.go:217-219` ("invalid state") and **closes the client**. Events that
  arrive after `c.nsps.Store` but before our installer finishes run with a
  partially installed middleware/listener set (today: no listener yet → silently
  dropped).
- **Disconnect** sources: engine close (reader goroutine or ping timer) →
  `sio/client.go:233-247` → `socket._onclose`; client DISCONNECT packet
  (`sio/socket.go:545-546`, today on goroutine P); server `s.Disconnect(true)` from
  the auth middleware (`registrar.go:259,268`) → `client._disconnect`
  (`sio/client.go:133-140`).
- `_onclose` (`sio/socket.go:618-639`): emits `"disconnecting"`, `_cleanup`
  (`leaveAll`, `nsp.Remove`), `client._remove`, `connected=false`, emits
  `"disconnect"` → our hook (`registrar.go:306-340`): `disconnectHandler.Handle`
  (gRPC/NATS cleanup, `internal/application/usecase/disconnect/handler.go:110`)
  **then** `sessionStore.Delete` (order is load-bearing, `registrar.go:323-339`).
- **Yes, disconnect is observed before packets still in the library are
  processed.** Today, already-spawned P/L goroutines keep running after
  disconnect; `dispatch` re-checks `s.Connected()` (`sio/socket.go:761`) so the
  listener is skipped, but middleware (auth `Validate` against the just-deleted
  session) still runs. With lanes, queued events are dropped at close.

---

## 8. Namespaces

One `Socket` per (client, namespace): `Client.nsps map[nsp]*Socket`
(`sio/client.go:25`, stored `:124`). The gateway only uses `/`
(`registrar.go:124`). **Lanes will hang off `*socket.Socket`**, not the engine
connection.

---

## 9. Inbound events and proposed lanes

All 45 registrars (`cmd/gateway/providers.go:121-171`). Constants are from
`internal/domain/event/events.go` unless noted.

| Lane | Events (constant → wire name, `events.go` line) |
|---|---|
| `presence` | `Heartbeat` "HEARTBEAT" (:94), `AppState` "app:state" (:110), `UserPresenceUpdate` "user:presence:update" (:620), `ChatTypingStart` "CHAT_TYPING_START" (:604), `ChatTypingEnd` "CHAT_TYPING_END" (:610) |
| `chat` | `DirectMessageSend` (:142), `EditDirectMessage` (:153), `DirectMessageDeliveredAck` (:194), `DirectMessageSeenAck` (:217), `DirectMessageDeleteForMeSync` (:257), `DirectMessageDeleteForEveryoneSync` (:290), `DirectMessageClearSync` (:325), `DirectMessageDeleteChatSync` (:358), `PinChatSync` (:569), `ArchiveChatSync` (:590), `ChatJoin` (:122), `ChatLeave` (:132) |
| `call` | `CallStart` "call:start" (:846), `CallRejected` (:898), `CallRingingAccepted` (:861), `CallAccept` (:912), `CallJoinWithWebRTC` (:945), `CallConnectWebRtc` (:957), `CallRestartIce` (:970), `CallProduce` (:980), `CallConsume` (:996), `CallSetPreferredLayers` (:1008), `CallGetProducers` (:1020), `CallMuteToggle` (:1033), `CallStatus` (:1085), `CallReconnected` (:1066), `CallLeaved` "call:leaved" (:1072) |
| `default` | `identify.EventIdentify` "IDENTIFY" (`internal/interfaces/socketio/identify/identify.go:55`), `AccessTokenResume` "auth:access-token:resume" (:87), `DeviceSyncNext` (:399), `GetMyDevices` (:665), `GetMyFullDevices` (:680), `GetUserDevices` (:707), `UserPresenceContacts` (:626), `SyncDeviceRequestBootstrap` (:425), `SyncDeviceBootstrapAccepted` (:458), `SyncDeviceBootstrapBatch` (:502), `SyncDeviceBootstrapSessionInfo` (:521), `SyncDeviceBootstrapGetConversions` (:527), `SyncDeviceBootstrapCompleted` (:537), **and any unmapped/unknown event** (the `NOT_FOUND` `OnAny` path, `registrar.go:358-401`) |

Notes:

- **Conflict with the task text:** there is **no inbound `call:end`.** Call
  teardown is `call:leaved` (`CallLeaved`, :1072); `call:ended` (`CallEnded`, :1078)
  is server→client only. Also, `callRoomId` is server-assigned and returned only in
  `call:ringing` after `call:start` has persisted state
  (`call/callstart/handler.go:228-279`), so a client can only send `call:leaved` for
  that room after it has seen `call:ringing`. The `CALL_NOTFOUND` race described in
  the task is therefore only reachable for `call:leaved`/`call:reject`/`call:accept`
  sent quickly against an *existing* room (e.g. accept vs. leave). Ordering in the
  `call` lane still fixes that class.
- **There are no inbound online/offline events.** Online/offline is a side effect
  of `app:state` (`internal/application/usecase/appstate/usecase.go:87-94`:
  `SetActive` then synchronous NATS `Publish`) and of connect/disconnect.
- **Typing → `presence`** (recommended). Justification: START and END are in the
  same lane, so START-before-END holds either way; both share the high-frequency
  `signal` rate-limit class with heartbeat/app:state/presence
  (`providers.go:368-375`); each is a single `RouteToUser`
  (`usecase/chattypingstart/chat_typing_start_usecase.go:62`), whereas a
  `DIRECT_MESSAGE_SEND` holds the chat lane for a block check plus an `AppendBatch`
  bounded at 10 s (`config.local.yaml:123`). Putting typing in `chat` would delay
  typing indicators behind message persistence. Cost: TYPING_END and the
  following DIRECT_MESSAGE_SEND are in different lanes and may be processed in
  either order (receivers already clear typing on message arrival client-side —
  to be confirmed, Q6).
- **Auth-bypass events:** exactly one — `AccessTokenResume`
  (`registrar.go:55-57`). It goes into `default` and is ordered with the other
  `default` events. It is **not** ordered against `chat`/`call`/`presence` events
  sent right after it (Q5).
- `UserPresenceContacts` is a batch read (`read` rule, `providers.go:373`), so it
  is in `default`, not `presence`, to avoid stalling heartbeat/app:state behind a
  `ResolveMany`.

---

## 10. Rate-limit configuration vs. queue capacity

Rules: `cmd/gateway/providers.go:335-422`; values identical in local/develop/qa
(`config/config.*.yaml:194-215`). The rule's effective per-socket burst is
`capacity / cost` of the **per-user** bucket (the per-IP bucket is
`ip_multiplier: 3` times larger, `config.local.yaml:188`, so the user bucket binds).

| Lane | Rule (capacity / cost → burst) | Max burst | ≤ 64? |
|---|---|---|---|
| `presence` | signal 30/1 → **30** | 30 | ✅ |
| `chat` | send 10/1 → 10; mutate 5/1 → 5; mutate 5/2 → 2; signal 30/1 → **30**; room 10/1 → 10 | 30 | ✅ |
| `call` | call_init 10/2 → 5; room 10/1 → 10; call_signal 50/1 → **50** | 50 | ✅ (tight) |
| `default` | room 10/2 → 5 (IDENTIFY, DEVICE_SYNC_NEXT); auth 5/1 → 5; read 20/2 → 10; bootstrap 30/2 → 15, 30/1 → 30; **bootstrap_transfer 200/1 → 200** | **200** | ❌ |
| unknown events | default rule capacity 0 = pass-through (`config.local.yaml:214`, `providers.go:420`) | unbounded | n/a |

`default` fails the check because of `sync:device:bootstrap:{batch,session:info,get:conversions}`.
The bootstrap batch protocol is sequential (`batchIndex == nextBatchIndex`,
`events.go:487-495`), so a real 200-deep burst from one socket is unlikely, but the
validator will flag it. Options: per-lane override (e.g. `default: 256`), or
accept a startup warning (Q3).

---

## 11. Project conventions

- **Config:** YAML sections in `internal/config/config.go` (e.g. `SocketIOConfig`
  `:90-99`, `yaml:"socketio"` `:17`), mapped in `internal/config/runtime.go:103-111`
  to `internal/infrastructure/config/socketio_config.go:11-22`, validated by
  `Validate() error` (`socketio_config.go:36`, aggregated at
  `internal/infrastructure/config/config.go:26-45`) → **invalid config fails
  startup**; non-positive optional knobs are soft-corrected to defaults in
  providers (`cmd/gateway/providers.go:179-244`). New keys:
  `socketio.lanes.enabled`, `socketio.lanes.queue_capacity`,
  `socketio.lanes.event_timeout`, `socketio.lanes.overflow_disconnect_after`
  (0 = disabled), optional `socketio.lanes.queue_capacity_overrides`.
- **Metrics:** OpenTelemetry via `otelkit`, exported over OTLP (no Prometheus client in
  `go.mod`). Custom instruments use `otel.Meter(name)` with dotted names, e.g.
  `"notification_buffer.messages_buffered"`
  (`internal/infrastructure/messaging/kafka/notification_buffer.go:28,93-107`).
  Proposed names: `socket_lane.queue_depth`, `socket_lane.overflow`,
  `socket_lane.dropped_on_disconnect`, `socket_lane.wait` (s),
  `socket_lane.process` (s), `socket_lane.timeout`, `socket_lane.panic`,
  `socket_lane.active_workers`, `socket_lane.abandoned_handlers`, attribute `lane`
  only. Once collected these become `socket_lane_overflow_total` etc. in Prometheus.
- **Logging:** `log/slog` with `logkit.Component("socketio")`; panic logging via
  `logPanic` (`panicguard.go:48-56`) including `debug.Stack()`.
- **Panic recovery:** listener panics → `protectListeners` + `WithErrorRecovery`
  (emits `INTERNAL_SERVER_ERROR`); middleware panics → auth middleware `recover`
  (`registrar.go:207-215`); `OnAny` → `registrar.go:362-370`; connection and
  disconnect callbacks have their own `recover`.
- **Bounded non-blocking queue precedent:** `AsyncRunner.Run` drops on full
  (`internal/infrastructure/async/runner.go:78-87`).

---

## 12. Existing load-test / benchmark harness

- **None.** No `func Benchmark*`, no `bench/`, `loadtest/`, k6/vegeta configs.
- Reusable **integration harness:** `internal/interfaces/socketio/handler/panicguard_test.go:29-30`
  runs the real zishang520 server behind `Install` and talks to it over a raw
  Engine.IO v4 websocket (`httptest`, `gorilla/websocket`, already an indirect dep).
- `go.uber.org/goleak` is only in `go.sum` (transitive), **not a direct dependency** →
  idle-exit tests will use a `runtime.NumGoroutine` check unless you approve adding it.

Baseline run (unmodified tree, `GOMODCACHE=~/go/pkg/mod`,
`go build ./... && go vet ./... && go test -race -count=1 ./...`):
build and vet pass, 145 packages `ok`, **one pre-existing failure**:

```
--- FAIL: TestNotificationBuffer_FlushOnSize (0.00s)
    testing.go:1617: race detected during execution of test
FAIL	socket-gateway-service/internal/infrastructure/messaging/kafka	5.295s
```

The race is in the test fake (`notification_buffer_test.go:32` write vs `:69` read),
unrelated to sockets (Q7).

---

## 13. Decision: ordering boundary and dependency patch

**Boundary:** `sio/client.go:216` — the last point where packets are still on the
single per-connection reader goroutine. A queue at `protectListeners` would be too
late: auth (`registrar.go:194`) and rate limiting (`middleware.go:45`) already run
concurrently on goroutine P.

**A dependency patch is required.** `_onpacket`, `onevent`, `dispatch`, `run` and
`ack` are unexported. The library offers no hook between `ondecoded` and the
`go` statement, and no option to disable either goroutine. Rejected
non-patch alternative: stamp a sequence number in an engine `"data"` listener and
make goroutine P wait its turn in the first middleware. That fails because
there is no identity linking the raw frame to the decoded args in middleware. It also
keeps one blocked goroutine per event, so there is still no bound and no backpressure.

**Proposed minimal patch** (vendored at exactly v2.5.0 into
`third_party/socket.io`, `replace github.com/zishang520/socket.io/v2 => ./third_party/socket.io`):

1. `sio/socket.go`: add an optional per-socket router
   `type EventRouter func(s *Socket, args []any)` stored in an
   `atomic.Pointer`, set via `(*Socket).SetEventRouter`. Add `routeEvent(packet) bool`
   that builds `args` exactly as `onevent` does (including `s.ack(id)` as last arg)
   and hands them to the router; returns `false` when no router is set.
2. `sio/socket.go`: add exported `(*Socket).RunEvent(args []any)` = `OnAny`
   listeners + `run(...)` + **synchronous** final callback (no inner `go`). Same
   body as `onevent`/`dispatch`, minus the goroutine.
3. `sio/client.go:216`: for `EVENT`/`BINARY_EVENT` only, `if socket.routeEvent(packet) { return }`
   before the existing `go socket._onpacket(packet)`. CONNECT, DISCONNECT, ACK keep
   their current handling.
4. With no router set (`socketio.lanes.enabled=false`), every line of the original
   code path executes unchanged, including both `go` statements.

Every changed line will be marked `// PATCH(ordered-lanes):` and listed in
`third_party/socket.io/PATCHES.md`.

**Build impact (conflict to resolve):** `devops/dockerfiles/Dockerfile` runs
`COPY go.mod go.sum ./` then `RUN go mod download` *before* `COPY . .`. With a
local `replace`, `go mod download` fails because `./third_party/socket.io` is not
yet in the image. The Dockerfile needs one extra `COPY third_party ./third_party`
before `go mod download` (Q8). `.dockerignore` excludes `*.md`, which only drops
`PATCHES.md` from the image (harmless).

**Lane admission and gating.** The router is installed **first thing** in our
`"connection"` callback with lanes **gated**: events are queued but no worker
starts. The gate opens as the last step of the callback, after auth `Use`,
rate-limit `Use`, `Bind`, and `OnAny` are installed. This closes the setup-window
gap from §7 (first events such as `IDENTIFY` are queued, not raced). If
the socket was disconnected during setup (`hello.OnConnect` or rate-limit identity
check), the lanes are closed instead of opened.

**Worker model:** on-demand worker per lane, as specified (`running`/`closed`
under a small mutex, re-check under lock before exit). Timeout without an extra
goroutine per event: the worker runs the event inline and arms
`time.AfterFunc(event_timeout)`. If the timer fires first, it bumps the lane
generation under the lock, counts the handler as abandoned, and starts a
replacement worker for the rest of the queue. When the abandoned call finally
returns, its goroutine sees the stale generation and exits without touching the
queue. On the happy path this costs zero extra goroutines (runtime timers don't
use goroutines). The alternative (one exec goroutine per event plus `select`) is
simpler but doubles goroutines per active lane. Peak lane goroutines =
active lanes + abandoned handlers. Idle sockets have 0.

**Event timeout default:** must be ≥ the longest single downstream deadline,
or the lane abandons handlers that are still inside a legitimate gRPC budget.
That is `grpc.device_event_store.timeout: 10s` (`config.local.yaml:123`); the
others are 5 s (`:91,99,107,115,131,139`) and `async_runner.task_timeout: 5s` (`:146`).
`DIRECT_MESSAGE_SEND` does a block check and then `AppendBatch` sequentially
(`directmessagesend/handler.go:204,221`), so **15 s** (5 s + 10 s) is proposed (Q1).
*(Revised after review: the default is now **20 s**. See §18.)*

---

## Decisions (answers to the open questions below)

| # | Decision |
|---|---|
| Q1 | `socketio.lanes.event_timeout` default **15 s**. *Revised after review to **20 s**, because 15 s left no headroom above the 5 s + 10 s downstream deadlines (§18).* |
| Q2 | Handlers keep `context.Background()`. A timeout releases the lane only; the abandoned handler keeps running, is counted in `socket_lane.abandoned_handlers`, and ordering against the next event in that lane is **not** guaranteed in that case. Disconnect cancels the per-socket ctx; that stops the worker from waiting and drops queued events, but does not interrupt middleware or handler bodies already running (they also use `context.Background()`). |
| Q3 | Per-lane capacity override; **`default` lane = 256**, others 64. Startup check compares each lane's capacity with the largest `capacity/cost` burst mapped to it. |
| Q4 | Overflow → **ACK only**: `{"error":"overloaded","retry_after":1}`; no new client event. |
| Q5 | `auth:access-token:resume` is ordered only within the `default` lane. |
| Q6 | Typing START/END → **`presence`** lane. |
| Q7 | Fix the race in the Kafka notification-buffer test fake so `go test -race ./...` can pass. |
| Q8 | Add `COPY third_party ./third_party` before `go mod download` in `devops/dockerfiles/Dockerfile`. |
| Q9 | No new test dependencies: raw Engine.IO websocket frames + `runtime.NumGoroutine` checks. |

## Open questions (answered — see Decisions)

1. **Event timeout default:** 15 s (sum of sequential DM-send downstream deadlines), or 10 s (longest single deadline)?
2. **Handler ctx:** keep handlers on `context.Background()` (timeout only releases the lane; abandoned handlers keep running and can overlap the next event; disconnect does not cancel in-flight work), **or** also change the ≈80 `HandleInbound(context.Background(), …)` sites in 45 `Bind` methods to use the lane ctx (mechanical, no business-logic change, real cancellation)?
3. **`default` lane capacity:** add a per-lane override (e.g. `default: 256`) to satisfy the bootstrap_transfer burst of 200, or keep 64 and log a startup warning?
4. **Overload signalling:** ACK-only `{"error":"overloaded","retry_after":N}` (invisible to clients that don't use `emitWithAck`; no handler uses ACKs today), or also emit a client event mirroring `rate_limit_exceeded` (that adds to the client protocol)? And what is `retry_after` for overload: `1`?
5. **`auth:access-token:resume` cross-lane ordering:** accept that it is only ordered within `default` (chat/call events sent immediately after a resume may still be validated against the old token), or route it through a per-socket barrier (all lanes drain first), which adds complexity?
6. **Typing lane:** confirm `presence` (recommended) over `chat`.
7. **Pre-existing race failure** in `internal/infrastructure/messaging/kafka` (`TestNotificationBuffer_FlushOnSize`): fix the test fake (tiny, unrelated diff) so `go test -race ./...` can pass, or leave it and report it as pre-existing?
8. **Dockerfile:** approve adding `COPY third_party ./third_party` before `go mod download`?
9. **Test deps:** OK to keep using raw Engine.IO websocket frames (existing harness pattern) instead of adding a Socket.IO client library, and `NumGoroutine` instead of adding `goleak`?

---

# Part II — Implementation and final report

Part I line numbers refer to upstream v2.5.0. In Part II, `third_party/socket.io/...`
is the patched copy. All other paths are relative to the repository root.
All command output below was produced on this machine (darwin, Go 1.25.2,
`GOMAXPROCS=10`).

## 14. Files changed

**Gateway code (ours).** `git diff --stat`: 17 tracked files changed, +333 / −14.

| File | Change |
|---|---|
| `internal/interfaces/socketio/lanes/lanes.go` (new) | Lane core: `Table`, `Config`, `Set`, admission, on-demand worker, timeout, panic recovery, `Close`. |
| `internal/interfaces/socketio/lanes/metrics.go` (new) | `Metrics` interface, `NoopMetrics`, OTel instruments. |
| `internal/interfaces/socketio/lanes/recorder.go` (new) | `RecordingMetrics`, used by tests and the benchmark. |
| `internal/interfaces/socketio/lanes/{lanes,metrics}_test.go` (new) | Unit tests. |
| `internal/interfaces/socketio/handler/lanes.go` (new) | `Lanes` config type, `attachLanes` (router → `Enqueue` → `RunEvent`), overload ACK. |
| `internal/interfaces/socketio/handler/registrar.go` | `Install(..., laneCfg *Lanes)`. Attaches the gated lanes before `hello.OnConnect`, closes them on `"disconnecting"` and on a connection-callback panic, and opens them at the end of setup. |
| `internal/interfaces/socketio/handler/lanes_integration_test.go` (new), `panicguard_test.go` | Integration tests (real server, raw websocket). |
| `cmd/gateway/providers.go` | `socketLaneTable()` (`:443`) and `provideSocketLanes()` (`:506`). |
| `cmd/gateway/app.go`, `wire_gen.go`, `wire.go` | Wiring. `wire_gen.go:570-571` is a `HAND-EDIT` block, following the existing hand-edits in that file. |
| `cmd/gateway/socket_lanes_test.go` (new) | Mapping and startup-validation tests. |
| `internal/config/{config,runtime,validate}.go`, `internal/infrastructure/config/socketio_config.go`, `internal/config/config_test.go` | `socketio.lanes.*` config. |
| `config/config.{local,develop,qa}.yaml` | `socketio.lanes` section. |
| `go.mod` | `replace github.com/zishang520/socket.io/v2 => ./third_party/socket.io` (+3 lines). `go.sum` is unchanged. |
| `devops/dockerfiles/Dockerfile` | `COPY third_party ./third_party` before `go mod download` (Q8). |
| `internal/infrastructure/messaging/kafka/notification_buffer_test.go` | Test-fake race fix (Q7). |
| `bench/directmessage/bench_test.go` (new) | Benchmark matrix. Skipped unless `LANES_BENCH=1`. |

**Dependency patch (`third_party/socket.io`).** An exact copy of v2.5.0 plus
`PATCHES.md`. `diff -r` against the module cache shows two files changed,
**56 lines added and 0 removed**:

- `socket/client.go`: 3 lines.
- `socket/socket.go`: 1 struct field, plus `EventRouter`, `SetEventRouter`,
  `routeEvent` and `RunEvent` (`:1019-1068`).

## 15. Event flow before and after

**Before** (lanes disabled, or upstream): see §2. Goroutine P is created per
packet at `third_party/socket.io/socket/client.go:219`
(`go socket._onpacket(packet)`). Goroutine L is created per event in `dispatch`
(`socket.go:755-758`, `go func(err)`). Auth, rate limiting and the listener run
concurrently, in arbitrary order.

**After** (lanes enabled):

| # | Step | Location | Goroutine |
|---|---|---|---|
| 1–9 | Unchanged: websocket reader → engine → decoder → `ondecoded` | §2 | reader R |
| 10 | EVENT / BINARY_EVENT → `socket.routeEvent(packet)`. Builds args, appends `s.ack(id)` last, calls the router | `third_party/socket.io/socket/client.go:216-218`, `socket.go:1036-1047` | R |
| 11 | Router: `cfg.Table.LaneFor(name)` → `set.Enqueue`. Non-blocking; starts a worker only if the lane is idle and open | `handler/lanes.go:35-58`, `lanes/lanes.go:312-339`, `push` `:411-436` | R |
| 12 | Worker pops in FIFO order and runs `exec` (timeout, wait/process metrics) | `lanes.go:456-483`, `:487-520` | lane worker W |
| 13 | `Run`: if the socket context is still alive → `s.RunEvent(args)`: `OnAny` listeners, then `s.run` (auth `Use`, then rate-limit `Use`), then the final callback **synchronously** → `EmitUntyped` → `protectListeners` → handler | `handler/lanes.go:42-48`, `socket.go:1052-1068`, `registrar.go:209`, `:301`, `:364`, `:373` | W |
| 14 | The handler returns, so `exec` returns and the worker takes the next event of that lane | `lanes.go:479-481` | W |

CONNECT, DISCONNECT, ACK and BINARY_ACK keep the upstream path (§5: inbound
ACKs are never used by this gateway).

## 16. Ordering boundary and goroutine audit after the patch

**Boundary fixed:** `client.go` `ondecoded`, on the single reader goroutine, the
last point where packet order is known (§13).

Audit of the path from `ondecoded` to the handler with lanes enabled:

| Location | `go` statement | Status |
|---|---|---|
| `third_party/socket.io/socket/client.go:219` `go socket._onpacket` | Only for non-EVENT packets, or when no router is set. | Not on the event path. |
| `third_party/socket.io/socket/socket.go:758` `go func(err)` in `dispatch` | `dispatch` is only reached via `_onpacket`/`onevent`. | Not on the event path. |
| `lanes.go:323` (Enqueue), `:354` (Open), `:575` (abandon) `go l.work(gen)` | The lane worker. At most one owner per lane, enforced by `running`/`gen` under `l.mu`. | **The only goroutine on the path.** |
| `go s.onLimit()` in `noteOverflow` | Disconnect after N consecutive overflows. Runs once per socket, and is off by default. | Not on the event path. |
| `go s.onAbandon()` in `abandonLimit` (`lanes.go:626`) | Disconnect when the abandon limit is hit with `on_abandon_limit: close`, or when a `reject` pause outlives the max pause (§19). Runs once per socket. | Not on the event path. |
| `context.AfterFunc` in `exec` (`lanes.go:494`) | A runtime timer. Its callback runs on a new goroutine only if the event's context ends before the event finishes (timeout or disconnect). | Abandonment only. |
| `time.AfterFunc` in `abandon` (`lanes.go:548`) | The max-pause timer of a `reject` pause. Its callback runs on a new goroutine only if the pause is still active when it fires; it is stopped when the pause ends. | Abandon limit only. |

The result is zero uncontrolled `go` statements between `ondecoded` and the
worker. Handler-internal goroutines are unchanged (§3): the joined ones are
harmless, and `AsyncRunner` fire-and-forget work is a known limitation (§28).

**Correction to §13:** the timeout is implemented with `context.WithTimeout` +
`context.AfterFunc` (`lanes.go:492-494`), not `time.AfterFunc`. The semantics
are the same. In addition, socket close (which cancels the parent context)
triggers the same abandonment hand-off, so a disconnect never waits for a
running handler.

Outbound order is unaffected. `eio/transports/websocket.go:128`
(`go w.send(packets)`) runs at most one send at a time, serialized by the
engine's `flushMu` and writable flag (`eio/engine/socket.go:509`).

## 17. Final lane mapping

Defined in `cmd/gateway/providers.go:443` (`socketLaneTable`). This is the §9
table, except that the two direct-chat receipts moved from `chat` to
`receipt` (§30). Typing is in `presence` (Q6), and unmapped events go to
`default`. Startup fails if any registrar's event has no explicit lane
(`TestSocketLanes_EveryProductionEventHasExplicitLane`,
`TestSocketLanes_FailsStartupForEventWithoutLane`).

| Lane | Events |
|---|---|
| `presence` | HEARTBEAT, app:state, user:presence:update, CHAT_TYPING_START, CHAT_TYPING_END |
| `chat` | DIRECT_MESSAGE_SEND, EDIT_DIRECT_MESSAGE, CHAT_JOIN, CHAT_LEAVE (4) |
| `chat_delete` | delete-for-me / delete-for-everyone / clear / delete-chat sync (4) |
| `chat_pin` | directchat:pin:message, directchat:unpin:message, PIN_CHAT_SYNC, ARCHIVE_CHAT_SYNC (4) |
| `receipt` | DIRECT_MESSAGE_DELIVERED_ACK, DIRECT_MESSAGE_SEEN_ACK (2) |
| `call` | call:start, reject, ringing-accepted, accept, join-with-webrtc, connect-webrtc, restart-ice, produce, consume, set-preferred-layers, get-producers, mute-toggle, status, reconnected, call:leaved (15) |
| `default` | IDENTIFY, auth:access-token:resume, device sync/next, get-my-devices, get-my-full-devices, get-user-devices, user presence contacts, all sync:device:bootstrap:* events, and any unknown event |

## 18. Queue capacity and configuration

`socketio.lanes` (`internal/config/config.go`, validated in
`internal/config/validate.go`, mapped in `internal/config/runtime.go`):

| Key | Default | Notes |
|---|---|---|
| `enabled` | `true` (when omitted) | `false` → `provideSocketLanes` returns nil → the original upstream dispatch, unchanged. |
| `queue_capacity` | `100` | Per lane, per socket. Must not be negative. |
| `queue_capacity_overrides` | `{default: 256}` in YAML | Keys must be lane names (an unknown key fails startup). Values must be > 0. |
| `event_timeout` | `20s` (`lanes.DefaultEventTimeout`, also set in all three YAML files) | Must not be negative. See the reasoning below. |
| `overflow_disconnect_after` | `0` (off) | Disconnect after N consecutive overflows on a socket. Rejections caused by the abandon limit do not count. |
| `on_abandon_limit` | `reject` (when omitted, and set in all three YAML files) | What a lane does when it times out while its previously abandoned handler is still running (§19). `reject` pauses that lane and answers its events with the overloaded ACK until the abandoned handlers return. `close` closes the socket. Any other value fails validation (`validate.go`) and startup (`provideSocketLanes`). There is no "off": both actions keep the cap. |
| `max_pause_multiplier` | `3` (`lanes.DefaultMaxPauseMultiplier`, also when `0` or omitted; set in all three YAML files) | Bounds a `reject` pause to `max_pause_multiplier × event_timeout` (60 s with the defaults). A lane still paused after that closes its socket, counted as `abandon_limit{action="close"}` (§19). Must not be negative. Ignored with `close`. |

**Why 20 s.** The timeout must never fire on a handler that is still inside
its legitimate downstream budget. The slowest handler, `DIRECT_MESSAGE_SEND`,
makes two sequential gRPC calls bounded by their own client deadlines: the
block check (5 s) and `AppendBatch` (10 s, `grpc.device_event_store.timeout`).
That is 15 s of downstream time alone.

On top of that, the worker's timer also covers time that is not downstream
I/O:
- the auth middleware;
- the rate-limit middleware (Redis L2, bounded at 50 ms);
- validation and response building;
- the socket write;
- goroutine scheduling, which grows under CPU saturation. The benchmark
  measured handler p99 in the seconds when the box was overloaded (§26).

With a 15 s timeout, a handler that legitimately used both full budgets would
be abandoned at the boundary. That costs ordering (the next event overlaps
it) and, with the abandon limit (§19), can pause the lane (`reject`) or close
the socket (`close`).

20 s is 15 s plus 5 s of headroom (one third). A timeout should then mean
that something is really stuck (a handler not bounded by any deadline), not a
slow but valid call.

**Burst check** (`providers.go:547-563`): for every registrar, `provideSocketLanes`
compares the rule's `capacity/cost` with its lane's capacity and logs
`"socket lane smaller than rate-limit burst"` if it is larger. With the shipped
config every lane passes: presence 30 ≤ 64, chat 30 ≤ 64, receipt 30 ≤ 64,
call 50 ≤ 64, default 200 ≤ 256. So no warning is logged
(`TestSocketLanes_BurstCheckLogsNoWarning`).

## 19. Worker lifecycle and scaling

- A `Set` holds 7 lanes. Each lane has a slice queue, a `head` index, and
  `running`, `gated`, `closed` and `gen` fields under one small mutex. The mutex
  is never held while middleware, a handler, or I/O runs (`lanes.go:249-251`,
  `:487-520`).
- **On demand:** `push` starts a worker only when it transitions the lane from
  idle to running (`:431-435`). The worker exits when the queue is empty,
  re-checked under the lock, so there is no lost wake-up
  (`TestNoLostWakeup_*`).
- **Gating:** lanes are created gated. Events received during connection setup
  are queued, and `Open()` at the end of setup starts them (`registrar.go:418-422`).
- **Idle cost:** 0 goroutines. `TestIdleLaneSetHeap`
  (`bench/directmessage/bench_test.go`) creates 100,000 idle `Set`s: 86.4 MB
  of heap, **864 B per socket** with 5 lanes, and no goroutines. The same
  test at 97e313c (4 lanes) gave 736 B, so the `receipt` lane costs 128 B per
  idle socket (§30). The 1,008 B reported earlier came from a different
  temporary test and is not comparable.
- **Active cost:** at most one goroutine per non-empty lane, plus abandoned
  handlers. At 1,000 sockets, the lanes-mode peak was 5–6k goroutines in every
  cell. That covers the client and server sides of 1,000 websockets plus the
  workers. With 100k sockets, the worker count is bounded by
  `active lanes ≤ 5 × sockets`, and in practice by the number of sockets
  currently sending.
- **Queue memory** is released once a drained queue grew beyond `releaseCap`
  (`popLocked`).
- **Abandoned-handler cap** (added after review).
  - Without a cap, a downstream that is always slower than `event_timeout`
    leaked one more running handler per timeout: the replacement worker took
    the next event, which also timed out, and so on.
  - Now each lane holds **at most one** abandoned handler (`lane.abandoned`,
    guarded by `l.mu`).
  - If a lane times out while its previous abandoned handler is still running
    (the **abandon limit**), `abandon` (`lanes.go:526-577`) does not start a
    replacement worker. What happens next depends on
    `socketio.lanes.on_abandon_limit` (`lanes.Config.AbandonLimitAction`):
    - **`reject` (default).** The lane sets `rejecting` (`:540-549`) and
      stops:
      - its queued events are taken out and answered with `Overflow`, which
        the gateway sends as the existing
        `{"error":"overloaded","retry_after":1}` ACK (`rejectAtLimit`,
        `:581-599`);
      - new admissions to that lane also return `Overflow` (`push`,
        `:417-419`);
      - no worker runs, so **nothing in that lane runs while its abandoned
        handlers are still running**;
      - when the last abandoned handler returns, `exec` ends the pause
        (`unpauseLocked`, `:399-409`, called at `:503-508`), and the next
        event starts a worker as usual.
      - Other lanes and the socket are unaffected.
      - The limit is counted once, as
        `socket_lane.abandon_limit{action="reject"}`, and logged.
        `socket_lane.paused` goes up by one while the lane is paused.
      - Every rejected event is counted in `socket_lane.overflow`. These
        rejections do not count toward `overflow_disconnect_after`.
      - **Max pause.** Entering the pause starts a timer of
        `max_pause_multiplier × event_timeout` (`:546-548`). If the lane is
        still paused when it fires, `pauseExpired` (`:603-610`) escalates to
        the `close` path below, counted as
        `socket_lane.abandon_limit{action="close"}` and logged as "stayed
        paused longer than the max pause". Ending the pause stops the timer,
        and a sequence number (`pauseSeq`) makes a stale timer a no-op. So
        a handler that never returns pauses its lane for at most the max
        pause, not forever.
    - **`close`.** `Set.abandonLimit` (`:614-629`):
      - counts `socket_lane.abandon_limit{action="close"}`;
      - logs a warning;
      - calls `Close` (drops the queue and cancels the socket context);
      - calls `Options.OnAbandonLimit`, which the gateway wires to
        `s.Disconnect(true)` (`handler/lanes.go`).
  - Worst case per socket, in both modes: 2 stuck handlers per lane, so 10 in
    total with 5 lanes (8 before the `receipt` lane), released when those
    handlers return.
  - The cap does not remove the one overlap allowed after the *first*
    timeout: the next event runs alongside the first abandoned handler (Q2).
    Reject mode only guarantees that nothing more runs in that lane once the
    limit is hit.
  - A timeout that happens after the previous abandoned handler finished does
    not trigger the limit.
  - Disconnect-driven abandonment never triggers the limit.
  - Tests:
    - `TestAbandonLimit_StuckDownstreamKeepsGoroutinesBounded` (`close`):
      200 sockets, every lane (`lanes.All()`, now 5), handlers that never return, 20 ms timeout, 300 ms
      flood. That would be about 15 stuck handlers per lane without the cap.
      It asserts:
      - the goroutine peak stays within 2 per lane plus 1 per socket;
      - exactly one abandon-limit close per socket;
      - the goroutine count returns to baseline after release.
    - `TestAbandonLimit_OnlyWhilePreviousAbandonedStillRuns` (`close`).
    - `TestAbandonReject_StuckDownstreamKeepsGoroutinesBounded` (`reject`):
      the same flood. It asserts:
      - the same goroutine bound;
      - exactly one `reject` limit per lane and 0 closes;
      - every lane still answers `Overflow`, not `Closed`;
      - after release, every lane accepts and runs a new event, and the
        goroutine count returns to baseline.
    - `TestAbandonReject_LanePausesWithoutReorderAndResumes` (`reject`):
      - A times out, B runs, and B times out while A still runs.
      - C and D, queued behind B, are rejected; E is rejected while A and B
        run; F is still rejected after A returns.
      - The presence lane keeps working.
      - After B returns, G, H, I and J run in order.
      - It asserts the run order `[A B G H I J]`, the rejected events
        `[C D E F]`, exactly one overlap (B with A), 4 overflows, 1 limit
        and 0 closes.
    - `TestAbandonReject_MaxPauseEscalatesToClose` (`reject`, max pause):
      100 sockets, handlers that never return, 20 ms timeout, multiplier
      3. It asserts:
      - every lane is rejected first (one `reject` limit per socket, the
        queued third event receives `Overflow`);
      - every socket is then closed, none before the max pause and none
        before its rejection (one `close` limit per socket);
      - `socket_lane.paused` peaks at 100 and returns to 0;
      - the goroutine peak stays within 2 per lane plus 1 per socket, and
        the count returns to baseline after release.
    - The two reject tests above and the end-to-end reject test set
      `MaxPauseMultiplier: 1000`, so they check the pause without the
      escalation.
    - `TestLanes_StuckDownstreamClosesSocketAtAbandonLimit` (`close`, end to
      end): the socket closes after exactly 2 timeouts, 18 queued events are
      dropped, and the disconnect cleanup runs once.
    - `TestLanes_StuckDownstreamRejectsLaneAndKeepsSocket` (`reject`, end to
      end, real server):
      - The queued event and a new event both receive
        `{"error":"overloaded","retry_after":1}` ACKs.
      - A ping on another lane is answered.
      - There are 0 disconnects.
      - After release, the next event runs, and the rejected events never
        ran.

## 20. Dependency patch

**Yes, a patch is needed** (reasons in §13). Three hunks, listed in
`third_party/socket.io/PATCHES.md`:

1. `client.go:216-218` routes EVENT / BINARY_EVENT to `routeEvent` before the
   upstream `go`.
2. `socket.go:126` adds the field `eventRouter atomic.Pointer[EventRouter]`.
3. `socket.go:1019-1068` adds `EventRouter`, `SetEventRouter`, `routeEvent`
   (the `onevent` arg building) and `RunEvent` (`onevent` + `dispatch` without
   the inner `go`).

With no router set, every upstream line runs unchanged. `PATCHES.md` documents
the rebase steps.

## 21. Middleware placement

Auth and rate limiting run **inside the lane worker**, through `RunEvent` →
`s.run`. So for each socket and lane they see events in packet order, and a
rate-limit rejection consumes the event's slot in order. The rejection frames
are identical in both modes (`TestLanes_RateLimitRejectionUnchanged`):

```
42["rate_limit_exceeded",{"event":"limited","limited_by":"user","retry_after":2}]
437[{"error":"rate_limited","retry_after":2}]
```

Auth rejection is also unchanged (`TestLanes_AuthRejectionUnchanged`). The
middleware completion assumption from §4 (`next` is called synchronously) holds
for both middlewares. A future violation is bounded by `event_timeout`.

## 22. Disconnect behaviour

- `s.On("disconnecting", laneSet.Close)` is registered right after the lanes
  are attached, before `hello.OnConnect` and every other listener
  (`registrar.go:167-169`). The connection-callback panic path also calls
  `Close` (`:138-139`), and so does the end of setup if the socket is already
  disconnected (`:422`).
- `Close` (`lanes.go:361-381`) is idempotent (`sync.Once`) and never waits:
  - it marks each lane closed, drops the queue, and records
    `socket_lane.dropped_on_disconnect`;
  - it cancels the socket context, so a running event is abandoned and its
    worker exits;
  - later admissions return `Closed`, and the event is dropped silently.
- Queued events whose socket closed while they waited are skipped
  (`handler/lanes.go:45`).
- With `on_abandon_limit: close`, the abandoned-handler cap (§19) also
  closes the socket through this path: `Close`, then `s.Disconnect(true)`,
  then the normal `"disconnecting"` and `"disconnect"` hooks. With the
  default `reject`, the cap disconnects only when a pause outlives the max
  pause (`max_pause_multiplier × event_timeout`).
- Already-running handlers finish on their own `context.Background()` (Q2).
  The existing `"disconnect"` hook (`registrar.go:321`: gRPC/NATS cleanup,
  then `sessionStore.Delete`) is unchanged.
- Verified by `TestLanes_DisconnectDropsQueuedAndRunsCleanup` (10 dropped,
  disconnect handler ran once, workers back to 0) and by
  `TestClose_DropsQueuedCancelsInFlightAndIsIdempotent`.

## 23. Metrics

OTel instruments (`lanes/metrics.go:67-103`). The only attribute is `lane`,
with values `presence`, `chat`, `receipt`, `call`, `default`
(`lanes.go` `Lane.String`). The `receipt` lane added a label value, not an
instrument.

| Instrument | Type |
|---|---|
| `socket_lane.queue_depth` | Int64Histogram (depth at admission and pop) |
| `socket_lane.overflow` | Int64Counter |
| `socket_lane.dropped_on_disconnect` | Int64Counter |
| `socket_lane.wait` | Float64Histogram, seconds (enqueue → start) |
| `socket_lane.process` | Float64Histogram, seconds (start → handler return) |
| `socket_lane.timeout` | Int64Counter |
| `socket_lane.panic` | Int64Counter |
| `socket_lane.active_workers` | Int64UpDownCounter |
| `socket_lane.abandoned_handlers` | Int64UpDownCounter |
| `socket_lane.abandon_limit` | Int64Counter, attributes `lane` and `action` (`reject` = lane paused, `close` = socket closed). Counts abandon-limit hits (§19). A `reject` pause that outlives the max pause is counted again as `close`. |
| `socket_lane.paused` | Int64UpDownCounter. Lanes currently paused by `reject` (§19). |

## 24. Tests

`go test -race -count=1 -v` over the lane, handler, appstate, gateway and
config packages: **94 `--- PASS` lines (subtests included), 0 FAIL, 0
SKIP**, `EXIT=0` (re-run after adding `max_pause_multiplier`). The
lane-specific and review-added tests are:

```
--- PASS: TestTable_UnmappedEventsUseDefault (0.00s)
--- PASS: TestConfig_Capacity (0.00s)
--- PASS: TestFIFO_RandomHandlerLatency (0.03s)
--- PASS: TestLanesRunConcurrently (0.00s)
--- PASS: TestSocketsDoNotSerializeEachOther (0.00s)
--- PASS: TestOverflow_RejectsWithoutBlockingOrSpawning (0.00s)
--- PASS: TestTimeout_ReleasesLane (0.05s)
--- PASS: TestPanic_RecoveredAndLaneContinues (0.00s)
--- PASS: TestClose_DropsQueuedCancelsInFlightAndIsIdempotent (0.00s)
--- PASS: TestIdleSocketHoldsNoGoroutines (0.00s)
--- PASS: TestNoLostWakeup_EnqueueRacesWorkerExit (0.20s)
--- PASS: TestNoLostWakeup_ConcurrentProducers (0.24s)
--- PASS: TestGatedUntilOpen (0.02s)
--- PASS: TestCloseWhileGated_DropsEverything (0.00s)
--- PASS: TestOverflowLimit_FiresOnceAfterConsecutiveOverflows (0.04s)
--- PASS: TestAbandonLimit_StuckDownstreamKeepsGoroutinesBounded (0.31s)
--- PASS: TestAbandonLimit_OnlyWhilePreviousAbandonedStillRuns (0.06s)
--- PASS: TestAbandonReject_StuckDownstreamKeepsGoroutinesBounded (0.32s)
--- PASS: TestAbandonReject_LanePausesWithoutReorderAndResumes (0.04s)
--- PASS: TestAbandonReject_MaxPauseEscalatesToClose (0.11s)
--- PASS: TestOTelMetrics_InstrumentsCreatedAndRecordingIsSafe (0.00s)
ok  	socket-gateway-service/internal/interfaces/socketio/lanes	2.852s
--- PASS: TestPanicGuardSuite_WithLanes (0.75s)
--- PASS: TestLanes_DirectMessageSendArrivesInOrder (0.37s)
--- PASS: TestLanes_AppStateFinalStateIsLastSent (0.06s)
--- PASS: TestLanes_CallStartThenLeavedStayOrdered (0.22s)
--- PASS: TestLanes_IndependentLanesDoNotBlockEachOther (0.00s)
--- PASS: TestLanes_OverflowAnswersOverloadedAck (0.00s)
--- PASS: TestLanes_RateLimitRejectionUnchanged (0.01s)
--- PASS: TestLanes_AuthRejectionUnchanged (0.02s)
--- PASS: TestLanes_DisconnectDropsQueuedAndRunsCleanup (0.02s)
--- PASS: TestLanes_PanicInLaneIsRecoveredAndLaneContinues (0.01s)
--- PASS: TestLanes_StuckDownstreamClosesSocketAtAbandonLimit (0.07s)
--- PASS: TestLanes_StuckDownstreamRejectsLaneAndKeepsSocket (0.07s)
ok  	socket-gateway-service/internal/interfaces/socketio/handler	3.887s
--- PASS: TestAppState_KnownBug_InFlightOnlineCanLandAfterDisconnectOffline (0.00s)
ok  	socket-gateway-service/internal/application/usecase/appstate	1.930s
--- PASS: TestSocketLanes_EveryProductionEventHasExplicitLane (0.00s)
--- PASS: TestSocketLanes_Assignments (0.00s)
--- PASS: TestSocketLanes_ConfigMapping (0.00s)
--- PASS: TestSocketLanes_UnknownAbandonLimitActionFails (0.00s)
--- PASS: TestSocketLanes_DisabledReturnsNil (0.00s)
--- PASS: TestSocketLanes_FailsStartupForEventWithoutLane (0.00s)
--- PASS: TestSocketLanes_UnknownOverrideLaneFails (0.00s)
ok  	socket-gateway-service/cmd/gateway	2.364s
--- PASS: TestSocketLanesYAMLAndMapping (0.02s)
--- PASS: TestSocketLanesEnabledDefaultsToTrue (0.00s)
--- PASS: TestValidateSocketLanesRejectsNegatives (0.01s)
ok  	socket-gateway-service/internal/config	1.799s
```

The 8 pre-existing panic-guard tests pass in both modes (without lanes, and
re-run with lanes as `TestPanicGuardSuite_WithLanes`). The lane and handler
packages were also stable at `-race -count=10` (`ok` for both), and
`TestAbandonReject_MaxPauseEscalatesToClose` at `-race -count=20`.

## 25. `go test -race ./...`

`go build ./... && go vet ./... && go test -race -count=1 ./...` → `EXIT=0`,
**148 packages `ok`, 94 without test files, no `FAIL`, no `DATA RACE`**
(re-run after adding `max_pause_multiplier`; `gofmt -l` on the touched files
prints nothing). The pre-existing
Kafka race (§12) is fixed (Q7).

## 26. Benchmark

**Setup** (`bench/directmessage/bench_test.go`). One process hosts a real
zishang520 server behind the real `Install`, with the real auth middleware and
session validator. The rate limiter is `nil`, so no rate-limit middleware is
attached and the offered load is not capped. It runs the real
`DIRECT_MESSAGE_SEND` handler: validator, response builder, UUIDv7 IDs, routing
dispatcher, local dispatch, and persist service. The message store is fake: its
`AppendBatch` sleeps for the configured latency. Clients are raw websocket
connections in the same process. Each client sends at a fixed rate and parses
the `DIRECT_MESSAGE_SEND_RESPONSE`, matching it by `clientMessageId`. Each cell
runs for 3 s, with production lane config (64 / default 256 / 15 s). Columns:
latency in ms; *wait* = time in the lane queue; *handler* = time inside the
listener; *reorders* = responses received out of send order on a socket.

Because clients and server share one process, every goroutine count in §26
(`runtime.NumGoroutine`, "goroutines idle→peak", and the goroutine dumps)
includes the client side too. Each client connection has at least 2
goroutines, a reader (`bench_test.go:311`) and a sender (`:497`), plus
whatever the websocket client library starts. These are not server-only
numbers.

Command:

```
LANES_BENCH=1 go test ./bench/directmessage/ -run TestDirectMessageMatrix -v -timeout 30m
```

### 26.1 Full matrix (first run, 807.9 s)

| sockets | latency | msg/s/socket | mode | sent | sent/s | acked | thrpt/s | ack p50 | ack p95 | ack p99 | wait p50 | wait p99 | handler p50 | handler p99 | max depth | overflow | reorders | goroutines idle→peak |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 1ms | 1 | baseline | 3 | 1 | 3 | 1 | 5.1 | 5.1 | 5.1 | – | – | 4.0 | 4.0 | – | – | 0 | 6→10 |
| 1 | 1ms | 1 | lanes | 3 | 1 | 3 | 1 | 3.7 | 3.7 | 3.7 | 0.0 | 0.0 | 2.4 | 2.4 | 1 | 0 | 0 | 6→8 |
| 1 | 1ms | 10 | baseline | 30 | 10 | 30 | 10 | 2.2 | 3.4 | 3.5 | – | – | 1.6 | 2.6 | – | – | 0 | 6→11 |
| 1 | 1ms | 10 | lanes | 30 | 10 | 30 | 10 | 2.5 | 4.4 | 4.8 | 0.0 | 0.2 | 1.7 | 2.5 | 1 | 0 | 0 | 6→11 |
| 1 | 1ms | 50 | baseline | 150 | 50 | 150 | 50 | 3.0 | 5.7 | 7.0 | – | – | 2.1 | 5.8 | – | – | 0 | 6→12 |
| 1 | 1ms | 50 | lanes | 150 | 50 | 150 | 50 | 2.0 | 4.4 | 6.7 | 0.0 | 0.1 | 1.5 | 4.8 | 1 | 0 | 0 | 6→9 |
| 1 | 1ms | 100 | baseline | 300 | 100 | 300 | 100 | 2.1 | 3.4 | 5.0 | – | – | 1.5 | 3.8 | – | – | 0 | 6→12 |
| 1 | 1ms | 100 | lanes | 300 | 100 | 300 | 100 | 1.8 | 4.0 | 7.6 | 0.0 | 0.2 | 1.4 | 4.1 | 1 | 0 | 0 | 6→12 |
| 1 | 1ms | 500 | baseline | 1500 | 500 | 1500 | 499 | 40.8 | 2435.8 | 2506.3 | – | – | 1.8 | 9.3 | – | – | 1160 | 6→119 |
| 1 | 1ms | 500 | lanes | 1500 | 500 | 1028 | 328 | 172.7 | 287.8 | 313.1 | 166.9 | 307.7 | 2.0 | 15.5 | 64 | 472 | 0 | 6→12 |
| 1 | 10ms | 1 | baseline | 3 | 1 | 3 | 1 | 25.1 | 25.1 | 25.1 | – | – | 21.7 | 21.7 | – | – | 0 | 6→9 |
| 1 | 10ms | 1 | lanes | 3 | 1 | 3 | 1 | 53.1 | 53.1 | 53.1 | 0.0 | 0.0 | 22.7 | 22.7 | 1 | 0 | 0 | 6→10 |
| 1 | 10ms | 10 | baseline | 30 | 10 | 30 | 10 | 12.9 | 18.5 | 19.3 | – | – | 11.5 | 16.0 | – | – | 0 | 6→11 |
| 1 | 10ms | 10 | lanes | 30 | 10 | 30 | 10 | 12.6 | 14.5 | 15.5 | 0.0 | 0.1 | 11.8 | 14.4 | 1 | 0 | 0 | 6→11 |
| 1 | 10ms | 50 | baseline | 150 | 50 | 150 | 50 | 12.5 | 17.3 | 19.3 | – | – | 11.2 | 16.0 | – | – | 0 | 6→12 |
| 1 | 10ms | 50 | lanes | 150 | 50 | 150 | 50 | 12.2 | 60.9 | 81.3 | 0.0 | 60.2 | 11.0 | 33.7 | 6 | 0 | 0 | 6→12 |
| 1 | 10ms | 100 | baseline | 300 | 100 | 300 | 100 | 12.3 | 17.3 | 22.6 | – | – | 11.1 | 17.4 | – | – | 4 | 6→13 |
| 1 | 10ms | 100 | lanes | 300 | 100 | 300 | 96 | 83.1 | 130.3 | 133.5 | 72.7 | 123.1 | 10.3 | 11.5 | 13 | 0 | 0 | 6→12 |
| 1 | 10ms | 500 | baseline | 1500 | 500 | 1500 | 498 | 10.3 | 11.8 | 18.9 | – | – | 10.2 | 15.0 | – | – | 34 | 6→23 |
| 1 | 10ms | 500 | lanes | 1500 | 500 | 351 | 95 | 677.0 | 697.7 | 706.3 | 666.4 | 695.4 | 10.3 | 13.4 | 64 | 1149 | 0 | 6→12 |
| 1 | 50ms | 1 | baseline | 3 | 1 | 3 | 1 | 55.0 | 55.0 | 55.0 | – | – | 53.3 | 53.3 | – | – | 0 | 6→9 |
| 1 | 50ms | 1 | lanes | 3 | 1 | 3 | 1 | 50.8 | 50.8 | 50.8 | 0.0 | 0.0 | 50.6 | 50.6 | 1 | 0 | 0 | 6→9 |
| 1 | 50ms | 10 | baseline | 30 | 10 | 30 | 10 | 50.9 | 53.2 | 53.6 | – | – | 50.5 | 51.9 | – | – | 0 | 6→9 |
| 1 | 50ms | 10 | lanes | 30 | 10 | 30 | 10 | 51.0 | 57.4 | 57.5 | 0.0 | 0.0 | 50.7 | 53.1 | 1 | 0 | 0 | 6→12 |
| 1 | 50ms | 50 | baseline | 150 | 50 | 150 | 49 | 50.9 | 52.0 | 55.2 | – | – | 50.6 | 54.8 | – | – | 0 | 6→14 |
| 1 | 50ms | 50 | lanes | 150 | 50 | 123 | 19 | 1946.9 | 3331.3 | 3339.3 | 1864.6 | 3288.8 | 50.5 | 55.8 | 64 | 27 | 0 | 6→12 |
| 1 | 50ms | 100 | baseline | 300 | 100 | 300 | 99 | 51.2 | 57.9 | 64.3 | – | – | 50.5 | 58.9 | – | – | 1 | 6→17 |
| 1 | 50ms | 100 | lanes | 300 | 100 | 122 | 19 | 2578.7 | 3423.1 | 3444.6 | 2527.9 | 3384.3 | 51.1 | 66.9 | 64 | 178 | 0 | 6→11 |
| 1 | 50ms | 500 | baseline | 1500 | 500 | 1500 | 491 | 51.5 | 77.7 | 108.3 | – | – | 50.7 | 70.4 | – | – | 215 | 6→55 |
| 1 | 50ms | 500 | lanes | 1500 | 500 | 122 | 19 | 3062.7 | 3366.4 | 3369.9 | 3011.7 | 3317.0 | 50.7 | 64.6 | 64 | 1378 | 0 | 6→12 |
| 1000 | 1ms | 1 | baseline | 3000 | 1001 | 3000 | 1000 | 2.0 | 8.2 | 17.9 | – | – | 1.4 | 11.5 | – | – | 0 | 3003→4022 |
| 1000 | 1ms | 1 | lanes | 3000 | 1000 | 3000 | 999 | 1.8 | 5.4 | 11.3 | 0.0 | 0.2 | 1.3 | 5.8 | 1 | 0 | 0 | 3003→4017 |
| 1000 | 1ms | 10 | baseline | 30000 | 8588 | 30000 | 8581 | 796.9 | 2292.9 | 2786.9 | – | – | 6.3 | 1549.0 | – | – | 17801 | 3005→8563 |
| 1000 | 1ms | 10 | lanes | 30000 | 9816 | 30000 | 9781 | 7.5 | 228.9 | 320.8 | 0.0 | 24.3 | 1.2 | 82.5 | 4 | 0 | 0 | 3003→4570 |
| 1000 | 1ms | 50 | baseline | 150000 | 6533 | 150000 | 6518 | 7523.8 | 19640.2 | 21419.9 | – | – | 16.4 | 18827.4 | – | – | 117568 | 3003→26005 |
| 1000 | 1ms | 50 | lanes | 150000 | 12137 | 91531 | 7075 | 4661.3 | 10804.7 | 11418.2 | 667.6 | 10328.2 | 3.1 | 1251.9 | 64 | 58469 | 0 | 3004→5131 |
| 1000 | 1ms | 100 | baseline | 300000 | 13262 | 300000 | 13211 | 9855.9 | 19569.7 | 21235.1 | – | – | 9.7 | 13952.2 | – | – | 231343 | 3003→26484 |
| 1000 | 1ms | 100 | lanes | 300000 | 56325 | 125725 | 21789 | 2244.8 | 4482.0 | 4818.5 | 403.9 | 4395.8 | 2.1 | 809.3 | 64 | 174275 | 0 | 3003→5795 |
| 1000 | 1ms | 500 | baseline | 794061 | 9801 | 269287 | 2939 | 19797.3 | 70402.9 | 78415.9 | – | – | 305.2 | 66835.4 | – | – | 213392 | 3004→224507 |
| 1000 | 1ms | 500 | lanes | 1400410 | 26349 | 146283 | 2732 | 20437.7 | 47648.0 | 48628.8 | 2554.8 | 26078.4 | 2.3 | 2915.1 | 64 | 1251022 | 32 | 3003→109230 |
| 1000 | 10ms | 1 | baseline | 3000 | 1000 | 3000 | 996 | 11.6 | 74.1 | 278.9 | – | – | 10.6 | 188.0 | – | – | 0 | 3003→4158 |
| 1000 | 10ms | 1 | lanes | 3000 | 1000 | 3000 | 996 | 12.0 | 361.9 | 464.4 | 0.0 | 10.4 | 10.5 | 402.9 | 1 | 0 | 0 | 3006→4218 |
| 1000 | 10ms | 10 | baseline | 30000 | 10001 | 30000 | 9967 | 97.5 | 997.9 | 1181.0 | – | – | 14.3 | 716.4 | – | – | 8890 | 3003→7907 |
| 1000 | 10ms | 10 | lanes | 30000 | 9959 | 30000 | 9717 | 19.9 | 569.3 | 653.4 | 0.0 | 435.8 | 10.6 | 188.4 | 9 | 0 | 0 | 3003→5222 |
| 1000 | 10ms | 50 | baseline | 150000 | 17397 | 150000 | 17080 | 3445.8 | 6926.5 | 7711.9 | – | – | 36.9 | 4265.1 | – | – | 113452 | 3003→44266 |
| 1000 | 10ms | 50 | lanes | 150000 | 26310 | 105761 | 13975 | 2923.8 | 5141.9 | 5663.9 | 1730.2 | 5058.4 | 17.8 | 696.2 | 64 | 44239 | 0 | 3003→5663 |
| 1000 | 10ms | 100 | baseline | 298229 | 6316 | 269022 | 5265 | 24939.0 | 45119.5 | 47653.1 | – | – | 4469.3 | 39613.1 | – | – | 230241 | 3004→248783 |
| 1000 | 10ms | 100 | lanes | 300000 | 51710 | 87229 | 12131 | 4161.2 | 5919.5 | 6324.2 | 2070.1 | 5926.9 | 14.9 | 932.0 | 64 | 212771 | 0 | 3003→5968 |
| 1000 | 10ms | 500 | baseline | 1412006 | 29201 | 1253229 | 25875 | 9956.0 | 33912.2 | 41253.3 | – | – | 28.2 | 14828.1 | – | – | 1094790 | 3005→104089 |
| 1000 | 10ms | 500 | lanes | 1500000 | 43843 | 132147 | 3783 | 4694.3 | 9161.3 | 29412.8 | 2296.3 | 8720.2 | 11.8 | 1498.8 | 64 | 1367853 | 0 | 3003→5991 |
| 1000 | 50ms | 1 | baseline | 3000 | 1000 | 3000 | 983 | 50.3 | 50.8 | 52.7 | – | – | 50.2 | 51.0 | – | – | 0 | 3003→4076 |
| 1000 | 50ms | 1 | lanes | 3000 | 1000 | 3000 | 984 | 50.3 | 50.9 | 53.0 | 0.0 | 0.1 | 50.2 | 52.0 | 1 | 0 | 0 | 3003→4078 |
| 1000 | 50ms | 10 | baseline | 30000 | 10000 | 30000 | 9835 | 50.3 | 59.2 | 76.0 | – | – | 50.1 | 64.8 | – | – | 0 | 3003→4800 |
| 1000 | 50ms | 10 | lanes | 30000 | 10000 | 30000 | 9836 | 50.3 | 59.8 | 77.6 | 0.0 | 0.2 | 50.1 | 68.4 | 1 | 0 | 0 | 3003→4813 |
| 1000 | 50ms | 50 | baseline | 150000 | 41248 | 150000 | 40298 | 415.7 | 1661.7 | 2211.7 | – | – | 60.2 | 934.7 | – | – | 92682 | 3003→12006 |
| 1000 | 50ms | 50 | lanes | 150000 | 49827 | 116386 | 16793 | 2176.1 | 3744.9 | 3848.8 | 2104.3 | 3771.6 | 50.3 | 158.6 | 64 | 33614 | 0 | 3003→5990 |
| 1000 | 50ms | 100 | baseline | 300000 | 15640 | 300000 | 15551 | 9538.0 | 17112.7 | 18217.5 | – | – | 96.9 | 13993.7 | – | – | 252230 | 3008→72811 |
| 1000 | 50ms | 100 | lanes | 300000 | 78445 | 92141 | 12613 | 4119.8 | 5445.8 | 5634.3 | 3848.9 | 5438.2 | 50.2 | 726.8 | 64 | 207859 | 0 | 3003→5499 |
| 1000 | 50ms | 500 | baseline | 948036 | 12887 | 479872 | 6508 | 10637.1 | 61468.6 | 71347.6 | – | – | 94.9 | 47133.3 | – | – | 411616 | 3003→559512 |
| 1000 | 50ms | 500 | lanes | 1500000 | 56434 | 104725 | 3503 | 6904.0 | 11302.4 | 12024.1 | 4869.2 | 10739.2 | 50.3 | 1736.7 | 64 | 1395275 | 0 | 3003→5320 |

### 26.2 Re-run of the 1000-socket, 1 ms row (with a `timeouts` column)

| sockets | latency | msg/s/socket | mode | sent | sent/s | acked | thrpt/s | ack p50 | ack p95 | ack p99 | wait p50 | wait p99 | handler p50 | handler p99 | max depth | overflow | timeouts | reorders | goroutines idle→peak |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 1ms | 1 | baseline | 3000 | 1001 | 3000 | 1000 | 1.3 | 1.6 | 2.7 | – | – | 1.1 | 1.4 | – | – | – | 0 | 3003→4012 |
| 1000 | 1ms | 1 | lanes | 3000 | 1000 | 3000 | 1000 | 1.3 | 1.5 | 3.3 | 0.0 | 0.1 | 1.1 | 1.3 | 1 | 0 | 0 | 0 | 3003→4010 |
| 1000 | 1ms | 10 | baseline | 30000 | 10000 | 30000 | 9996 | 1.2 | 1.7 | 3.9 | – | – | 1.1 | 2.0 | – | – | – | 0 | 3003→4088 |
| 1000 | 1ms | 10 | lanes | 30000 | 10000 | 30000 | 9996 | 1.2 | 1.6 | 2.9 | 0.0 | 0.0 | 1.1 | 1.6 | 1 | 0 | 0 | 0 | 3003→4072 |
| 1000 | 1ms | 50 | baseline | 150000 | 49872 | 150000 | 49609 | 41.2 | 152.1 | 248.8 | – | – | 1.9 | 29.1 | – | – | – | 43394 | 3003→5338 |
| 1000 | 1ms | 50 | lanes | 150000 | 49865 | 150000 | 49638 | 34.5 | 114.6 | 182.6 | 0.3 | 109.1 | 1.6 | 48.3 | 20 | 0 | 0 | 0 | 3003→5652 |
| 1000 | 1ms | 100 | baseline | 300000 | 48939 | 300000 | 48545 | 721.3 | 3272.3 | 4364.5 | – | – | 6.5 | 2172.7 | – | – | – | 200944 | 3003→43090 |
| 1000 | 1ms | 100 | lanes | 300000 | 59332 | 142616 | 27575 | 1932.9 | 4100.6 | 4387.5 | 226.8 | 4126.1 | 2.0 | 174.1 | 64 | 157384 | 0 | 0 | 3003→5780 |
| 1000 | 1ms | 500 | baseline | 1244595 | 22052 | 952250 | 14648 | 12571.8 | 48535.9 | 55129.9 | – | – | 255.4 | 47842.4 | – | – | – | 789350 | 3003→427477 |
| 1000 | 1ms | 500 | lanes | 1500000 | 45857 | 161536 | 4896 | 2796.9 | 6773.2 | 29466.8 | 984.6 | 6084.0 | 1.7 | 1206.8 | 64 | 1338464 | 0 | 0 | 3003→5423 |

### 26.3 Reading the results

**Validity caveats.**

- Client and server share one process and 10 cores. From 50 msg/s per socket
  at 1,000 sockets (≥ 50k msg/s offered), the machine is CPU-saturated in
  **both** modes. Those cells measure the box, not the lane design.
- Saturated cells vary a lot from run to run. For example, 1000 × 1 ms × 10/s
  baseline had an ACK p50 of 796.9 ms in the first run and 1.2 ms in the
  re-run, and the 1-socket baseline at 500/s gave a p50 of 786 ms in an
  earlier smoke run versus 10.3 ms in 26.1.
- Compare modes within the same run. Do not compare a saturated cell across
  runs.

**Physics check: a single lane caps at about 1 / handler latency.** The
theoretical cap below is 1 / handler p50 from the same cell:

| Latency | Measured cap (one socket) | 1 / handler p50 |
|---|---|---|
| 1 ms | 328/s | 500/s (handler 2.0 ms) |
| 10 ms | 95–96/s | 97/s (handler 10.3 ms) |
| 50 ms | 19/s | 20/s (handler 50.7 ms) |

The measured caps match. At 1 ms the per-event overhead outside the handler
(about 1 ms of decode, middleware and write) is a large share of each event,
which explains why 328/s falls short of 500/s.

**Where the time goes.**

- Above the cap, the lane is the bottleneck, and the time is spent waiting,
  not processing. At 1 × 50 ms × 50/s, wait p50 is 1,864.6 ms and handler p50
  is 50.5 ms. The queue fills to 64 and the excess is answered `overloaded`
  (27–1,378 overflows per cell).
- Below the cap, wait is about 0, and ACK latency ≈ handler time + ~0.8 ms of
  transport and middleware (1 × 10 ms × 10/s: ack p50 12.6 ms, handler
  11.8 ms, wait 0.0).
- Middleware is not a bottleneck.

**Ordering.**

- Baseline reorders responses as soon as events overlap: 1,160 reorders at
  1 × 1 ms × 500/s, 215 at 1 × 50 ms × 500/s, and 17,801 at
  1000 × 1 ms × 10/s.
- In the first run, lanes mode showed 0 reorders in every cell except
  1000 × 1 ms × 500/s, which had 32 reorders and a 109,230-goroutine peak.
  §26.4 investigates that cell with timeout, abandoned and lane-worker columns.
  Summary:
  - **The first run was contaminated.** Terminal timestamps show it overlapped
    a second full matrix that was still running (14:25:09–14:37:36 vs
    14:28:13–14:41:48 UTC). That other run's baseline cell for the same row
    peaked at 1,129,286 extra goroutines. Two server-and-client stacks were
    competing for 10 cores.
  - **In lanes mode, reorders appear only together with timeouts.** I
    reproduced it twice by deliberately overlapping two bench processes:
    17 timeouts led to 10 reorders, and 89 timeouts led to 24 reorders. In
    both cells the timeouts were all lane timeouts (`timeouts` = `abandoned`),
    with 0 abandon-limit closes. The other 28 instrumented lanes cells had
    0 timeouts and 0 reorders, including cells with disconnect-driven
    abandonment (up to 76 abandoned, 0 timeouts).
    That matches the code: the only way lanes can reorder is that a timed-out
    handler keeps running while the next event in its lane starts (Q2, §28
    item 1). The abandon cap bounds this to one overlap per lane. It does not
    prevent it.
  - **The goroutine peak is a separate effect.** The two reorder cells peaked
    at 5,749 and 5,692 goroutines. The cells with large peaks (80k–267k) had
    0 timeouts, 0 abandoned handlers and 0 reorders. Their peak lane-worker
    count was at most 998, the limit for 1,000 sockets (1 active chat lane
    each). So the peaks are neither lane workers nor abandoned handlers.
    Goroutine dumps captured just after crossing the threshold contain only
    about 4.6–4.8k goroutines, so the peak is a short burst. The bursts were
    not captured in a trace, so their source is **unidentified**.

**Goroutines and boundedness.**

- Baseline peaks grow with load: 224,507, 248,783 and 559,512 at 1,000 sockets.
- Lanes mode stayed at 5–6k in every cell, because overflow turns excess load
  into immediate `overloaded` ACKs instead of parked goroutines.

**Pre-existing global contention (not caused by lanes).** A goroutine dump of
a saturated baseline cell (58,242 goroutines) shows two main groups:

- About 21.5k goroutines parked on the process-wide mutex inside
  `github.com/google/uuid@v1.6.0/version7.go:89`, reached via
  `internal/infrastructure/uuid/v7.go:54` from
  `directmessageresponse/builder.go:45` and the routing dispatcher
  (`routing/dispatcher/dispatcher.go:156`).
- About 19.6k goroutines parked in `WaitGroup.Wait`
  (`directmessagesendpersist/service.go:172`, `eventdispatcher/dispatcher.go:250`).

UUIDv7 generation is a gateway-wide serialization point under extreme load, in
both modes.

### 26.4 Investigation of the 1000 × 1 ms × 500/s cell (added after review)

The bench now reports these columns (`bench/directmessage/bench_test.go`):

- `timeouts`, `abandoned` and `abandoned peak`, from the lane metrics;
- `abandon-limit closes`, which became `abandon limits reject/close` once
  `on_abandon_limit` existed, plus `paused lanes peak` once the max pause
  existed;
- `peak lane workers`, the highest number of lane workers running at the same
  time;
- `server-closed sockets`, the client connections the server closed.

The event timeout comes from `LANES_BENCH_EVENT_TIMEOUT` (default
`lanes.DefaultEventTimeout`). None of these runs set the variable, so each
used the default of the binary it ran, and every result header prints it:

- **9 "pre-cap" cells used `event_timeout=15s`.** That binary was built before
  the cap and before the default was raised.
- **21 "cap" and "cap + trace" cells used `event_timeout=20s`.** That is the
  shipped default.
- **Both reorder cells used 20 s with the cap.**
- **Every "cap" cell below ran in what is now `on_abandon_limit: close`.**
  Those binaries predate the `reject` action. The reject-mode row is at the
  end of this section.

`LANES_BENCH_GOROUTINE_DUMP_MIN` writes one goroutine dump per mode the first
time the count crosses the threshold. `LANES_BENCH_TRACE` keeps a
`runtime/trace` flight recorder and writes it at the same point.

The tables below show only the lanes rows. Every baseline row in these runs
had 433k–1.28M reorders and peaks of 21k–634k goroutines. "Overlapped" means
a second bench process (heavy cells, 1,000 sockets × 500/s) ran on the same
machine at the same time, which reproduces the conditions of the first run
(§26.3).

**Solo runs, no other load.** Pre-cap rows used 15 s; cap rows used 20 s.

| Build | Run | timeouts | abandoned | peak lane workers | server-closed | reorders | goroutine peak |
|---|---|---|---|---|---|---|---|
| pre-cap | 1 | 0 | 0 | – | 0 | 0 | 5,283 |
| pre-cap | 2 | 0 | 0 | – | 0 | 0 | 6,123 |
| pre-cap | 3 | 0 | 0 | – | 0 | 0 | 5,498 |
| cap | 1 | 0 | 0 | – | 0 | 0 | 5,751 |
| cap | 2 | 0 | 0 | – | 0 | 0 | 5,398 |
| cap | 3 | 0 | 0 | – | 175 | 0 | 5,591 |

**Overlapped runs.** Rows marked † are the 10 ms and 50 ms cells from the
heavy process. All other rows are the 1 ms cell.

| Build | Cell | timeouts | abandoned (peak) | abandon-limit closes | peak lane workers | server-closed | reorders | goroutine peak |
|---|---|---|---|---|---|---|---|---|
| pre-cap | A 1 ms | 0 | 0 | – | – | 0 | 0 | 5,233 |
| pre-cap | A 10 ms † | 0 | 0 | – | – | 162 | 0 | **267,027** |
| pre-cap | A 50 ms † | 0 | 0 | – | – | 18 | 0 | 5,578 |
| pre-cap | B run 1 | 0 | 0 | – | – | 3 | 0 | 5,852 |
| pre-cap | B run 2 | 0 | 0 | – | – | 1 | 0 | **39,011** |
| pre-cap | B run 3 | 0 | 76 (61) | – | – | 112 | 0 | **80,203** |
| cap | A 1 ms | 0 | 0 | 0 | – | 0 | 0 | 5,778 |
| cap | A 10 ms † | 0 | 0 | 0 | – | 2 | 0 | 5,417 |
| cap | A 50 ms † | 0 | 0 | 0 | – | 57 | 0 | 5,353 |
| cap | B run 1 | 0 | 28 (18) | 0 | – | 157 | 0 | 5,740 |
| cap | B run 2 | 0 | 0 | 0 | – | 126 | 0 | 5,416 |
| cap | B run 3 | 0 | 0 | 0 | – | 19 | 0 | 5,533 |
| cap | A 1 ms | 0 | 0 | 0 | 586 | 215 | 0 | **200,710** |
| cap | A 10 ms † | 0 | 0 | 0 | 992 | 34 | 0 | 5,609 |
| cap | A 50 ms † | 0 | 0 | 0 | 978 | 776 | 0 | 5,350 |
| cap | B run 1 | 0 | 0 | 0 | 998 | 25 | 0 | **139,181** |
| cap | B run 2 | 0 | 0 | 0 | 862 | 134 | 0 | 5,987 |
| cap | B run 3 | 0 | 0 | 0 | 857 | 29 | 0 | 5,337 |
| cap + trace | A 1 ms | **17** | **17 (14)** | 0 | 951 | 268 | **10** | 5,692 |
| cap + trace | A 10 ms † | 0 | 0 | 0 | 995 | 0 | 0 | 5,197 |
| cap + trace | A 50 ms † | 0 | 0 | 0 | 992 | 0 | 0 | 5,332 |
| cap + trace | B run 1 | **89** | **89 (45)** | 0 | 888 | 238 | **24** | 5,749 |
| cap + trace | B run 2 | 0 | 0 | 0 | 839 | 0 | 0 | 5,819 |
| cap + trace | B run 3 | 0 | 0 | 0 | 980 | 0 | 0 | 6,142 |

In the last overlapped run, B wrote a flight-recorder trace. That run was the
most starved: ACK p50 was 307 s in the B reorder cell and 980 s in the A
reorder cell, while handler p99 was 3.3–4.8 s. I stopped it after about an
hour, before its fourth B iteration finished.

**What the data shows:**

1. **Reorders in lanes mode require timeouts.** 2 of 30 lanes cells had
   reorders, and both had timeouts (10 reorders with 17 timeouts, 24 with
   89). The other 28 cells had 0 timeouts and 0 reorders. In both reorder
   cells, reorders ≤ timeouts and `timeouts` = `abandoned`, which is what
   timeout-driven overlap predicts.
2. **The abandon cap bounds the overlap but does not prevent it.**
   `abandon-limit closes` was 0 in both reorder cells. So every timeout
   happened after the lane's previous abandoned handler had returned, and
   the cap permits exactly that one overlap per lane. FIFO holds only for
   handlers that finish within `event_timeout` (§28 item 1).
3. **Disconnect-driven abandonment does not reorder.** The cells with 76 and
   28 abandoned handlers had 0 timeouts and 0 reorders. A disconnected
   socket gets no further responses, so there is nothing for the overlap to
   reorder.
4. **The large goroutine peaks are neither lane workers nor abandoned
   handlers.** The 39k–267k peaks all had 0 timeouts and 0 abandoned
   handlers. Peak lane workers stayed ≤ 998, the limit of one active chat
   lane per socket. Goroutine dumps captured just after the count crossed the
   threshold (20k or 50k) contain only about 4.6–4.8k goroutines: client and
   server websocket I/O, the bench sender, the engine.io parser, and about
   233 lane workers waiting on the bench's own `RecordingMetrics` mutex (a
   bench artifact). So the peaks are short bursts. None was captured in a
   trace (the traced run had no lanes peak above 6.2k), so **their source
   remains unidentified**. They also do not line up with reorders: the
   reorder cells peaked at about 5.7k.
5. **The original 32-reorder, 109k-goroutine cell** fits this data:
   - it ran overlapped with another full matrix (§26.3);
   - it had no timeout column, so its timeouts are not directly proven;
   - its reorders match the timeout pattern reproduced here;
   - its goroutine peak matches the unrelated bursts seen in overlapped runs.

**Reject mode (`on_abandon_limit: reject`, the default) with the max pause.**
These rows come from one binary, built after the max pause was added. The
three commands below ran one after another, each to completion, with no
other bench or test process running (checked with `ps` before each run).
The machine was an Apple M1 Pro, 10 cores, `GOMAXPROCS=10`. Each result
header printed the mode, `event_timeout` and the max pause:

```
GOMAXPROCS=10 duration/cell=3s on_abandon_limit=reject event_timeout=20s max_pause=1m0s (multiplier 3)
GOMAXPROCS=10 duration/cell=3s on_abandon_limit=reject event_timeout=200ms max_pause=600ms (multiplier 3)
GOMAXPROCS=10 duration/cell=3s on_abandon_limit=close event_timeout=200ms max_pause=600ms (multiplier 3)
```

The bench now splits `abandon limits` into `reject/close` and adds
`paused lanes peak` (the peak of `socket_lane.paused`). Lanes rows only, one
run each:

| Mode | event_timeout / max pause | timeouts | abandoned (peak) | abandon limits reject/close | paused lanes peak | peak lane workers | server-closed | reorders | goroutine peak | overflow | acked |
|---|---|---|---|---|---|---|---|---|---|---|---|
| reject | 20 s / 60 s | 0 | 0 (0) | 0/0 | 0 | 883 | 0 | 0 | 5,710 | 1,273,703 | 226,297 |
| reject | 200 ms / 600 ms | 3,348 | 3,348 (789) | 938/446 | 367 | 972 | 443 | 1,508 | 5,627 | 1,003,615 | 209,538 |
| close | 200 ms / (unused) | 3,654 | 3,654 (927) | 0/701 | 0 | 1,341 | 693 | 1,232 | 5,967 | 652,890 | 154,759 |

The baseline rows of these runs had 1,175,276–1,241,014 reorders and
goroutine peaks of 230,844–518,305, in line with the earlier baseline rows.

**Comparison with the close-mode rows.**

- **At 20 s, reject behaves like the earlier close-mode ("cap") solo
  runs.** It had 0 timeouts, 0 reorders and 0 abandon limits, as did cap
  runs 1–3. Its goroutine peak (5,710) is within the cap range of
  5,398–5,751. It had 0 server-closed sockets; cap runs had 0, 0 and 175.
  The earlier solo runs did not record peak lane workers. Overlapped cap
  runs recorded 839–998, compared with 883 here. With no timeouts, the
  action never comes into play, so this row only shows that reject mode
  costs nothing when the limit is not hit.
- **At 200 ms, both modes time out a lot, and the action makes a
  difference.**
  - **Abandon limits.** In reject mode, 938 lanes hit the limit and paused.
    446 of them were still paused after the 600 ms max pause and were
    escalated to close. Close mode closed 701 sockets at the limit.
  - **Server closes.** Reject mode closed fewer sockets: 443, against 693
    in close mode. Those numbers are close to the 446 escalations and the
    701 close limits. They do not have to match exactly: the baseline rows
    of the same runs (lanes off) also had 113, 143 and 0 server-closed
    sockets, so this load can close sockets in other ways. In reject mode,
    the lanes close a socket only when a pause expires, never at the first
    limit hit.
  - **Reorders.** Reorders were 1,508 in reject mode and 1,232 in close
    mode. Neither mode prevents reorders, because both keep the one overlap
    after the first timeout (§19, §28 item 1). The bench counts reorders
    only on successful ACKs, so the overloaded ACKs sent during a pause are
    not counted. Reject mode keeps more sockets open, so more sockets can
    have that first overlap. These are single runs, so the difference
    between 1,508 and 1,232 is not significant.
  - **Peak lane workers and goroutines.** Reject mode peaked at 972 lane
    workers and 5,627 goroutines. Close mode peaked at 1,341 and 5,967.
    Both stay far below the baseline peaks. In both modes, abandoned
    handlers peaked at under one per socket (789 and 927).
  - **Max pause relative to the timeout.** At 200 ms with the default
    multiplier, the max pause is only 600 ms. In this overloaded cell, about
    half of the pauses (446 of 938) lasted longer than that. With the
    production values (20 s timeout, 60 s max pause), a pause expires only
    if a handler is stuck for more than a minute after its lane's second
    timeout.

Run each line on its own, one after another, never overlapping:

```
go test -c -o /tmp/dmbench.test ./bench/directmessage/
B="LANES_BENCH=1 LANES_BENCH_SOCKETS=1000 LANES_BENCH_RATES=500 LANES_BENCH_LATENCIES=1ms"
env $B LANES_BENCH_ON_ABANDON_LIMIT=reject /tmp/dmbench.test -test.run TestDirectMessageMatrix -test.v
env $B LANES_BENCH_ON_ABANDON_LIMIT=reject LANES_BENCH_EVENT_TIMEOUT=200ms /tmp/dmbench.test -test.run TestDirectMessageMatrix -test.v
env $B LANES_BENCH_ON_ABANDON_LIMIT=close  LANES_BENCH_EVENT_TIMEOUT=200ms /tmp/dmbench.test -test.run TestDirectMessageMatrix -test.v
```

### 26.5 Does per-socket Chat FIFO cause an unacceptable regression for `DIRECT_MESSAGE_SEND`?

**No, not within the production rate limits, and with the caveat below.**

- The `send` rule allows 5 msg/s sustained per user, with a burst of 10
  (`config.develop.yaml`). That is well below the single-lane cap at realistic
  downstream latencies (≈90/s at 10 ms, ≈20/s at 50 ms).
- At these rates lanes match baseline:
  - 1 × 10 ms × 10/s: ack p50 12.6 ms vs 12.9 ms.
  - 1 × 50 ms × 10/s: 51.0 ms vs 50.9 ms.
  - 1000 × 50 ms × 10/s: 50.3 ms in both modes.
- At 1,000 sockets × 10/s with 1 ms or 10 ms latency, the first run showed
  lower ACK latency with lanes (p50 7.5 ms vs 796.9 ms; 19.9 ms vs 97.5 ms).
  **This is not a property of FIFO, and lanes do not make a single message
  faster.**
  - The gain comes from removing baseline's goroutine explosion and the
    contention it causes. Baseline runs every in-flight event concurrently
    (peaks of 8,563 and 7,907 goroutines in those cells). Those goroutines
    compete for CPU and serialize on the process-wide `google/uuid` v7 mutex
    (the goroutine dump in §26.3 shows where they park).
  - That inflates the handler's own time: handler p99 was 1,549 ms in baseline
    vs 82.5 ms with lanes at 1 ms latency, and 716 ms vs 188 ms at 10 ms.
  - Lanes cap concurrency at one handler per socket and lane, so there is
    less contention.
  - When baseline was not contended, the two modes were equal: in the 26.2
    re-run, ACK p50 was 1.2 ms in both modes at 1000 × 1 ms × 10/s.
  - Any bounded-concurrency scheme would show the same gain. Fixing the UUID
    mutex (§29) would shrink baseline's penalty.
- The worst realistic case is a full burst of 10 at 50 ms: the 10th message
  waits ≈ 9 × 50 ms ≈ 450 ms. Baseline would answer faster, but out of order.
- Above 1/latency per socket, lanes cap throughput by design, and the excess
  gets `overloaded` ACKs. That is the intended backpressure. FIFO was not
  weakened to improve these numbers.

**Caveat (data-backed risk, now addressed).** The `chat` lane used to carry
delivered/seen receipts (signal rule, burst 30, 20/s) together with sends.
§26.6 measured it: at 50 ms downstream latency a full seen burst pushed send
ACK p50 to about 2.4 s and overflowed the chat lane. Receipts now have their
own lane (§30). The `chat` lane still carries edits, deletes and syncs; watch
`socket_lane.wait{lane="chat"}` and `socket_lane.overflow{lane="chat"}`. Do
not drop FIFO.

**Bottleneck identification.** When a lane is saturated, wait ≫ handler time,
so the limit is serialization behind the downstream call
(`AppendBatch`), not middleware or the lane machinery. Per-event lane overhead
is in the noise: lanes' handler p50 matches baseline's in unsaturated cells.

### 26.6 Receipt lane: send wait under receipt bursts (§30)

**Question:** does separating receipts reduce send wait under receipt bursts,
without breaking ordering or adding meaningful memory?

**Answer: yes.** Under a full seen burst, send ACK p99 fell from 151–403 ms
to 93–105 ms at 10 ms latency, and p50 fell from about 2.4 s (with chat-lane
overflow) to 51 ms at 50 ms latency. Every run had 0 reorders for sends and
for receipts, and no socket was closed. Idle memory grows by 128 B per socket
(736 → 864 B).

**Setup** (`TestReceiptLaneScenarios`, `bench/directmessage/bench_test.go`):
- The same server as §26, with the real `DIRECT_MESSAGE_SEEN_ACK` handler
  added. Its Redis cursor check is a fake that sleeps for the *receipt
  latency* and always reports "advanced"; the Kafka publisher is a no-op.
- One socket sends `DIRECT_MESSAGE_SEND` at the `send` limit (burst 10, then
  5/s) and, at the same time, `DIRECT_MESSAGE_SEEN_ACK` at the `signal` limit
  (burst 30, then 20/s; `config.qa.yaml:210-215`). Each run lasts 5 s:
  35 sends and 130 seen ACKs. The limiter itself is `nil`, as in §26; the
  client paces at exactly the maximum the limits allow.
- "before" maps the seen ACK to `chat` (the previous table), "after" to
  `receipt`. The toggle is the bench's own lane table; there is no
  production flag.
- Receipt latency is the time to the handler's `DIRECT_MESSAGE_SEEN_ACK`
  echo, which the handler emits before the cursor check
  (`directmessageseenack/handler.go:100-111`). So it measures the lane wait
  plus a little handler time; the cursor latency delays the *next* receipt.
- Wait and max depth are per lane (a bench-only wrapper around
  `RecordingMetrics`). Goroutines count both client and server (§26).
- Apple M1 Pro, `GOMAXPROCS=10`. Background load during the run: a
  virtual machine at about 84% of one core plus editor/browser processes.
  `ps` showed no other test or benchmark running.

Command (one run, 114.1 s):

```
LANES_BENCH=1 go test -run '^TestReceiptLaneScenarios$' -v -count=1 ./bench/directmessage/
```

Raw output (3 runs per scenario, modes interleaved; latencies in ms):

| scenario | send latency | receipt latency | run | seen ACK lane | sends sent/acked | send ACK p50 | p95 | p99 | receipts sent/echoed | receipt p50 | p95 | p99 | chat wait p50 | p99 | receipt wait p50 | p99 | max depth chat/receipt | overflow | reorders send/receipt | closed | goroutines idle→peak |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| A | 10ms | 10ms | 1 | chat (before) | 35/35 | 21.1 | 392.6 | 403.0 | 130/130 | 0.7 | 257.8 | 299.2 | 0.0 | 381.9 | – | – | 39/0 | 0 | 0/0 | false | 6→11 |
| A | 10ms | 10ms | 1 | receipt (after) | 35/35 | 10.9 | 86.8 | 97.2 | 130/130 | 0.5 | 239.5 | 280.4 | 0.0 | 82.9 | 0.0 | 280.1 | 9/29 | 0 | 0/0 | false | 6→11 |
| A | 10ms | 10ms | 2 | chat (before) | 35/35 | 20.9 | 227.8 | 265.3 | 130/130 | 0.6 | 330.7 | 381.9 | 0.0 | 381.7 | – | – | 39/0 | 0 | 0/0 | false | 6→11 |
| A | 10ms | 10ms | 2 | receipt (after) | 35/35 | 10.9 | 82.7 | 93.1 | 130/130 | 0.6 | 238.4 | 281.0 | 0.0 | 82.6 | 0.0 | 280.0 | 9/29 | 0 | 0/0 | false | 6→11 |
| A | 10ms | 10ms | 3 | chat (before) | 35/35 | 21.9 | 141.2 | 151.5 | 130/130 | 0.8 | 360.2 | 403.2 | 0.0 | 402.9 | – | – | 39/0 | 0 | 0/0 | false | 6→11 |
| A | 10ms | 10ms | 3 | receipt (after) | 35/35 | 12.2 | 94.2 | 104.9 | 130/130 | 1.2 | 249.8 | 294.2 | 0.0 | 93.5 | 0.0 | 293.7 | 9/29 | 0 | 0/0 | false | 6→11 |
| A | 50ms | 50ms | 1 | chat (before) | 35/34 | 2353.6 | 3212.5 | 3266.1 | 130/129 | 2407.6 | 3165.0 | 3218.9 | 2406.3 | 3218.6 | – | – | 64/0 | 2 | 0/0 | false | 6→12 |
| A | 50ms | 50ms | 1 | receipt (after) | 35/35 | 51.4 | 406.4 | 456.4 | 130/130 | 1497.0 | 1539.2 | 1541.8 | 0.0 | 403.6 | 1496.5 | 1540.5 | 9/31 | 0 | 0/0 | false | 6→11 |
| A | 50ms | 50ms | 2 | chat (before) | 35/34 | 2427.3 | 3288.5 | 3340.6 | 130/129 | 2430.9 | 3239.4 | 3293.8 | 2429.1 | 3293.0 | – | – | 64/0 | 2 | 0/0 | false | 6→13 |
| A | 50ms | 50ms | 2 | receipt (after) | 35/35 | 53.4 | 405.7 | 455.9 | 130/130 | 1502.2 | 1548.0 | 1554.0 | 0.0 | 405.5 | 1499.5 | 1553.3 | 9/31 | 0 | 0/0 | false | 6→13 |
| A | 50ms | 50ms | 3 | chat (before) | 35/33 | 2406.3 | 3117.2 | 3173.5 | 130/130 | 2410.1 | 3226.7 | 3229.6 | 2408.4 | 3228.2 | – | – | 64/0 | 2 | 0/0 | false | 6→11 |
| A | 50ms | 50ms | 3 | receipt (after) | 35/35 | 51.1 | 402.7 | 453.6 | 130/130 | 1502.1 | 1540.7 | 1551.2 | 0.0 | 402.6 | 1501.7 | 1550.6 | 9/31 | 0 | 0/0 | false | 6→12 |
| B | 50ms | 1ms | 1 | chat (before) | 35/35 | 53.7 | 430.5 | 480.9 | 130/130 | 2.3 | 555.3 | 561.1 | 1.6 | 560.8 | – | – | 39/0 | 0 | 0/0 | false | 6→13 |
| B | 50ms | 1ms | 1 | receipt (after) | 35/35 | 51.5 | 403.7 | 454.1 | 130/130 | 0.6 | 27.1 | 33.1 | 0.0 | 403.4 | 0.0 | 32.5 | 9/29 | 0 | 0/0 | false | 6→12 |
| B | 50ms | 1ms | 2 | chat (before) | 35/35 | 52.9 | 446.3 | 496.7 | 130/130 | 2.6 | 259.5 | 403.9 | 1.7 | 446.4 | – | – | 39/0 | 0 | 0/0 | false | 6→11 |
| B | 50ms | 1ms | 2 | receipt (after) | 35/35 | 51.9 | 407.6 | 459.6 | 130/130 | 0.7 | 25.7 | 31.9 | 0.0 | 407.0 | 0.0 | 31.7 | 9/29 | 0 | 0/0 | false | 6→12 |
| B | 50ms | 1ms | 3 | chat (before) | 35/35 | 54.7 | 433.6 | 483.6 | 130/130 | 3.3 | 485.9 | 540.7 | 1.5 | 540.4 | – | – | 39/0 | 0 | 0/0 | false | 6→13 |
| B | 50ms | 1ms | 3 | receipt (after) | 35/35 | 51.3 | 403.0 | 453.4 | 130/130 | 0.6 | 26.3 | 32.0 | 0.0 | 402.9 | 0.0 | 31.8 | 9/29 | 0 | 0/0 | false | 6→11 |

Idle heap (`TestIdleLaneSetHeap`, 100,000 idle `Set`s, 3 runs each, identical):

| Tree | Lanes | Heap | Per socket | Goroutines |
|---|---|---|---|---|
| 97e313c (receipts in `chat`) | 4 | 73.6 MB | 736 B | 2→2 |
| working tree (`receipt` lane) | 5 | 86.4 MB | 864 B | 2→2 |

Summary (ranges over the 3 runs):

| Scenario | Mode | Send ACK p50 / p99 (ms) | Receipt p50 / p99 (ms) | Chat wait p99 (ms) | Overflow | Reorders |
|---|---|---|---|---|---|---|
| A, 10 ms / 10 ms | before | 20.9–21.9 / 151.5–403.0 | 0.6–0.8 / 299.2–403.2 | 381.7–402.9 | 0 | 0 |
| A, 10 ms / 10 ms | after | 10.9–12.2 / 93.1–104.9 | 0.5–1.2 / 280.4–294.2 | 82.6–93.5 | 0 | 0 |
| A, 50 ms / 50 ms | before | 2353.6–2427.3 / 3173.5–3340.6 | 2407.6–2430.9 / 3218.9–3293.8 | 3218.6–3293.0 | 2 per run | 0 |
| A, 50 ms / 50 ms | after | 51.1–53.4 / 453.6–456.4 | 1497.0–1502.2 / 1541.8–1554.0 | 402.6–405.5 | 0 | 0 |
| B, 50 ms send / 1 ms receipt | before | 52.9–54.7 / 480.9–496.7 | 2.3–3.3 / 403.9–561.1 | 446.4–560.8 | 0 | 0 |
| B, 50 ms send / 1 ms receipt | after | 51.3–51.9 / 453.4–459.6 | 0.6–0.7 / 31.9–33.1 | 402.9–407.0 | 0 | 0 |

Reading the results:
- **Sends no longer wait behind receipts.** After the change, chat wait p99
  (about 83–93 ms at 10 ms, 403–407 ms at 50 ms) is the send burst itself:
  the n-th of the 10 burst sends waits (n − 1) × the send latency. Before,
  sends also waited behind the 30-receipt burst.
- **A at 50 ms, before: the chat lane was overloaded.** 20 receipts/s ×
  50 ms plus 5 sends/s × 50 ms is 1.25 s of work per second, so the queue
  only grew: depth reached the cap of 64, 2 events per run got the overloaded
  ACK (1–2 of them sends), and send ACK p50 was about 2.4 s.
- **A at 50 ms, after: the receipt lane runs at exactly 100%.** 20/s × 50 ms
  is 1.0 s of work per second, so the initial 30-receipt backlog never
  drains, and receipts wait about 1.5 s (30 × 50 ms) for the whole run, with
  no overflow (max depth 31 of 64). Sends are unaffected. A sustained seen
  stream at the full `signal` rate with ≥ 50 ms cursor latency is the
  receipt lane's own limit (§28 item 14).
- **B: receipts no longer wait behind slow sends.** Receipt p99 fell from
  404–561 ms to 32–33 ms; send latency did not change.
- **Ordering:** 0 send reorders and 0 receipt reorders in all 18 runs. The
  FIFO, isolation and order tests in §30 cover this directly.
- **Goroutines:** peak 11–13 in both modes. One socket adds at most one
  more worker.
- **Memory:** +128 B per idle socket, 0 goroutines.

## 27. Before / after

| Aspect | Before | After (lanes enabled) |
|---|---|---|
| Per-socket order | None. Two `go` hops per event. | FIFO per socket and lane, from `ondecoded` through the handler. |
| Auth / rate limit | Concurrent, arbitrary order. | In the worker, in order. Rejection frames identical. |
| Goroutines per event | 2 (P + L) | 0 new per event; 1 worker per active lane |
| Idle socket | 0 goroutines | 0 goroutines, 864 B heap (5 lanes) |
| Overload | Unbounded goroutines (559k peak in the bench) | Bounded queue, `{"error":"overloaded","retry_after":1}` ACK, 5–6k peak |
| Events during connection setup | Could hit a partially installed socket (§7) | Queued (gated) until setup completes |
| Disconnect | In-flight P/L goroutines kept running middleware | Queue dropped, worker released, no waiting |
| Slow handler | Runs forever, invisible | Released after 20 s, counted as `timeout`/`abandoned`. At most 1 abandoned handler per lane. A second timeout while it runs either pauses that lane with overloaded ACKs until the handlers return, for at most `max_pause_multiplier × event_timeout` (60 s), then closes the socket (`reject`, default), or closes the socket at once (`close`). Counted in `abandon_limit{action}` and `paused` |
| Ordering evidence (bench) | Reorders whenever events overlap (up to 1,094,790 in one cell) | 0 reorders in 28 of 30 instrumented cells. The 2 exceptions (10 and 24 reorders) occurred only with lane timeouts under an overlapped, starved run (§26.4) |

## 28. Remaining limitations

1. **Handlers ignore the lane ctx** (Q2).
   - A timeout or disconnect releases the lane but cannot cancel handler work.
   - An abandoned handler can overlap the next event in its lane, which is the
     only way lanes can reorder.
   - The abandon limit (§19) bounds this to one overlapping handler per lane.
     After that, the lane pauses (`reject`) or the socket closes (`close`).
     It does not remove that first overlap.
   - Real cancellation means replacing `context.Background()` in about 80
     `Bind` sites.
2. **`AsyncRunner` fire-and-forget work** (presence subscribe/unsubscribe in
   chat join/leave, identify, heartbeat side effects) runs after the lane on a
   shared pool and can still reorder (§3).
3. **Cross-lane order is not guaranteed.** `auth:access-token:resume` is
   ordered only within `default` (Q5). TYPING_END in `presence` versus the
   next DIRECT_MESSAGE_SEND in `chat` can run in either order (Q6).
4. **Typing in `presence`** shares the lane with heartbeat and app:state. A
   slow `app:state` NATS publish delays typing indicators.
5. **The `chat` lane carries mutations together with sends** (§26.5
   caveat). Receipts moved to `receipt` (§30), which adds its own
   limitations (items 13–15).
6. **Dependency patch upgrade cost.** Every socket.io upgrade must re-apply 3
   hunks (56 lines) and re-check that `onevent`/`dispatch` still match
   `routeEvent`/`RunEvent` (`PATCHES.md`). The Dockerfile depends on
   `third_party/` being copied before `go mod download`.
7. **Middleware must call `next` synchronously.** That is true today (§4). An
   asynchronous middleware would make `RunEvent` return early, which breaks
   ordering, and only the timeout bounds a middleware that never calls `next`.
8. **Overload ACKs are invisible to clients that don't use `emitWithAck`**
   (Q4). No client event is emitted.
9. **Benchmark limits.**
   - The single-machine setup saturates at about 50k msg/s offered.
   - The downstream is a fake with a fixed sleep (no jitter, no gRPC).
   - Saturated cells are unstable across runs.
   - The original 32-reorder cell had no timeout column. Reorders were
     reproduced only in overlapped runs, and only together with lane timeouts
     (§26.4). Short goroutine bursts (up to 267k) in overlapped lanes cells
     are not lane workers or abandoned handlers. Their source is
     unidentified.
10. **Process-wide UUIDv7 mutex contention** (`google/uuid` `version7.go:89`)
    becomes a gateway-wide bottleneck under extreme load in both modes. This
    is pre-existing and out of scope. It is tracked as a follow-up in §29.
11. **An in-flight `app:state` can publish "online" after disconnect published
    "offline". This is pre-existing and not fixed by lanes.**
    - In the foreground path, `appstate.Service.Handle` calls
      `sessions.SetActive(socketID, true)` and only then
      `publisher.Publish(online)`
      (`internal/application/usecase/appstate/usecase.go:87-94`).
    - The `"disconnect"` hook (`registrar.go:321`) runs
      `disconnect.Service.Handle`, which reads the session, sees
      `Active == true`, and publishes `device-offline`
      (`internal/application/usecase/disconnect/handler.go`). It then calls
      `sessionStore.Delete`.
    - Neither path waits for the other. If disconnect runs between the
      handler's `SetActive` and its `Publish`, the order on NATS is
      offline, then online. Presence then shows a disconnected device as
      online until the presence service's own timeout.
    - **Pre-existing:** without lanes the handler runs on its own goroutine
      (`socket.go:758`) and disconnect never waited for it. With lanes, `Close`
      never waits either (§22), by design.
    - Lanes narrow the window but do not close it: app:state events still
      queued at disconnect are dropped and never run. Only one that is already
      running can race.
    - `TestAppState_KnownBug_InFlightOnlineCanLandAfterDisconnectOffline`
      (`internal/application/usecase/appstate/disconnect_race_test.go`) drives
      the real `appstate.Service` and `disconnect.Service` through this
      interleaving deterministically, and asserts the published order is
      `[device.offline, device.online]`.
    - A fix is business logic and out of scope here. Options: have the
      disconnect path mark the session as closing before reading `Active`, and
      have `appstate` re-check that flag after publishing (or publish under a
      per-session lock).
12. **The abandon limit under a gateway-wide downstream stall.**
    - The action is configurable through `socketio.lanes.on_abandon_limit`
      (§18, §19), which accepts `reject` (the default) or `close`. There is
      no "off", because that would remove the cap. The threshold is fixed:
      the second timeout in a lane while that lane's earlier abandoned
      handler is still running.
    - **Scenario:** a shared downstream (the message store, or the
      block-check gRPC) stalls for longer than 2 × `event_timeout` for
      everyone. Every socket that keeps sending on the affected lane hits
      the limit within about 40 s.
    - **With `close`: reconnect-storm risk.**
      - All those sockets are disconnected in the same window.
      - Clients that reconnect immediately produce a reconnect storm: auth,
        session setup and presence fan-out all hit at once, while the
        downstream is already degraded.
      - `handler/lanes.go` wires `OnAbandonLimit` to `s.Disconnect(true)`.
    - **With `reject` (default): no disconnects for stalls shorter than
      the max pause.**
      - Only the affected lane pauses. Its events get
        `{"error":"overloaded","retry_after":1}` until the stuck handlers
        return, and other lanes and the socket keep working.
      - Remaining risk 1: clients that ignore the overloaded ACK, or that do
        not use `emitWithAck` (§28 item 8), see silently dropped events in
        that lane during the stall.
      - Remaining risk 2: clients that retry after `retry_after` add load,
        but much less than a full reconnect.
      - Remaining risk 3 (now bounded): a handler that never returns used to
        keep its lane paused for the life of the socket. The pause now
        lasts at most `max_pause_multiplier × event_timeout` (60 s by
        default). After that, the socket is closed and counted as
        `socket_lane.abandon_limit{action="close"}`
        (`TestAbandonReject_MaxPauseEscalatesToClose`). The stuck handler
        itself still runs until it returns, because the lane ctx is not
        passed into handlers (§28 item 1). It stays counted in
        `socket_lane.abandoned_handlers`, and the cap still holds at 2 per
        lane.
      - Consequence: a stall longer than 2 × `event_timeout` + the max
        pause (about 100 s with the defaults) closes the sockets that keep
        sending on the affected lane, as `close` does. Those disconnects
        are spread over the stall instead of landing within about 40 s, but
        the reconnect-storm risk returns for stalls that long.
    - In both modes, sockets that send nothing more after their first timeout
      are unaffected.
    - **Detection:** a spike in
      `socket_lane.abandon_limit{action="reject"|"close"}`, together with
      `socket_lane.timeout`, and, in reject mode, `socket_lane.overflow`
      and `socket_lane.paused`.
    - **Further mitigation (not implemented):** jittered client reconnect
      backoff, which matters for `close`.
    - **Existing partial mitigation:** the gRPC circuit breaker
      (`grpc.resilience.breaker`: `failure_threshold: 5`,
      `open_timeout: 10s`) counts `DEADLINE_EXCEEDED` as a failure
      (`trip_codes` in `config.qa.yaml:90-93`,
      `internal/infrastructure/grpc/breaker/interceptor.go:81-87`). Once it opens,
      handlers fail fast instead of hanging, which stops new timeouts. I did
      not test whether it opens before the second lane timeout in a real
      stall.
13. **Receipts are no longer ordered relative to sends or edits from the
    same socket** (§30).
    - A delivered/seen ACK sent after a `DIRECT_MESSAGE_SEND` or
      `EDIT_DIRECT_MESSAGE` on the same socket can now run before it, and
      the other way round.
    - §30.3 found no gateway-side dependency between them: receipts refer to
      messages this device received, and their only shared state, the
      Redis watermark, is not written by the gateway.
    - Delivered and seen still keep their relative order, because they share
      the `receipt` lane.
14. **The `receipt` lane is saturated by a sustained seen stream at the full
    `signal` rate when the cursor check takes ≥ 50 ms.** One lane processes
    at most 1/latency events per second; 20/s × 50 ms fills it exactly, so a
    burst backlog never drains (§26.6: about 1.5 s receipt latency, no
    overflow). Sends are not affected. Watch
    `socket_lane.wait{lane="receipt"}` and
    `socket_lane.overflow{lane="receipt"}`.
15. **More stuck handlers per socket.** The abandon-limit worst case grows
    from 8 to 10 handlers per socket (2 per lane, §19), and idle memory from
    736 B to 864 B per socket.

## 29. Follow-ups

1. **`google/uuid` v7 mutex contention.**
   - Every `uuid.NewV7()` takes the process-wide `timeMu` in `getV7Time`
     (`github.com/google/uuid@v1.6.0/version7.go:89-90`) to keep IDs
     monotonic.
   - The gateway calls it for every message ID, call room ID, bootstrap
     session ID and routing trace ID
     (`internal/infrastructure/uuid/v7.go:53-58`, used by
     `directmessageresponse/builder.go:45` and
     `routing/dispatcher/dispatcher.go:156`).
   - Under extreme load it becomes a gateway-wide serialization point: about
     21.5k of 58k goroutines were parked there in a saturated baseline cell
     (§26.3).
   - It is pre-existing and affects both modes. It is also part of why
     baseline looked worse than lanes in §26.5.
   - Options, all of which need a decision on monotonicity guarantees:
     - a sharded or per-P generator that keeps per-shard monotonicity;
     - a lock-free generator (atomic CAS on `lastV7time`);
     - a different UUIDv7 library.
   - Measure with the bench at 1000 × 1 ms × 50–100/s before and after.
2. **app:state online-after-offline race** (§28 item 11). This is
   pre-existing business logic, and it is covered by a test that documents
   the current order.
3. **Pass the lane context into handlers** (§28 item 1). This would let a
   timeout or disconnect actually cancel downstream calls, which removes the
   only lane-side reorder path and the abandoned-handler cost.
4. **Run clients and server in separate processes to identify the goroutine
   spikes.**
   - The bench counts goroutines in one process that holds both sides
     (§26), so the 39k–267k bursts in §26.4 cannot be attributed to the
     server.
   - Put the load generator in its own process, sample `NumGoroutine` and
     the flight recorder only in the server process, and re-run the
     overlapped 1000 × 1 ms × 500/s cell.
5. **Abandon-limit action.**
   - Done:
     - `socketio.lanes.on_abandon_limit: reject | close`, default `reject`
       (§19, §28 item 12).
     - `socketio.lanes.max_pause_multiplier` (default 3) bounds a `reject`
       pause.
     - The reject-mode benchmark cell (§26.4).
   - Remaining:
     - Decide whether the threshold (currently the second overlapping
       timeout) should be configurable.
     - **Optional strict mode: reject from the first timeout.** Today the
       first timeout still lets the next event run alongside the abandoned
       handler. That overlap is the only way lanes reorder (§28 item 1,
       §26.4). A strict mode would pause the lane at the first timeout, so
       nothing in the lane would run while any handler of that lane is
       abandoned. It trades availability (more overloaded ACKs after a
       single slow event) for strict FIFO, and it would be a new value
       next to `reject` and `close`.
6. **Proposal only (not implemented): coalesce superseded seen receipts per
   chat inside the receipt lane (watermark semantics).**
   - A seen ACK is a watermark: a newer `lastSeenMsgId` for the same chat
     supersedes older ones, and the handler drops a cursor that is not newer
     than the stored one (§30.4).
   - Idea: when a seen ACK for chat X is admitted while an older seen ACK
     for X is still queued (not running) in the same socket's `receipt` lane,
     keep only the newer one.
   - Benefit: under the §26.6 saturation case (a full-rate seen stream with
     ≥ 50 ms cursor latency), the backlog would shrink to one entry per chat
     instead of growing (§28 item 14).
   - Open points before implementing:
     - The client protocol: every seen ACK is echoed today
       (`directmessageseenack/handler.go:100`). Coalescing would drop the
       echo for superseded ones, unless it answers them some other way.
     - Delivered ACKs must not be merged with seen ACKs, and the
       delivered/seen order must be kept.
     - It needs a payload-aware hook in the lane, which is generic today.
   - Measure first with `socket_lane.wait{lane="receipt"}` and
     `socket_lane.queue_depth{lane="receipt"}` in production.

## 30. Receipt lane (direct-chat delivered/seen)

Direct-chat delivered and seen receipts moved from `chat` into a new fifth
lane, `receipt`. Delivered and seen share that lane; nothing else moved.

### 30.1 Events moved

| Constant | Wire name | Handler `Event()` | Rate-limit rule |
|---|---|---|---|
| `event.DirectMessageDeliveredAck` (`internal/domain/event/events.go:194`) | `DIRECT_MESSAGE_DELIVERED_ACK` | `directmessagedeliveredack/handler.go:53` | `signal` (`cmd/gateway/providers.go:372`) |
| `event.DirectMessageSeenAck` (`events.go:217`) | `DIRECT_MESSAGE_SEEN_ACK` | `directmessageseenack/handler.go:53` | `signal` (`providers.go:373`) |

Both handlers are built in `cmd/gateway/wire.go:331` and `:336`
(`wire_gen.go:451`, `:453`) and registered through `provideRegistrars`
(`providers.go:147-148`, `wire_gen.go:535`). The lane table entries are
`providers.go:464-467`. Handler paths are under
`internal/interfaces/socketio/handler/directchat/`.

### 30.2 Events left where they were

- **No other inbound receipt event exists.** The lane table
  (`providers.go:443-501`) has no other delivered/seen/read event.
- **Outbound only, so not in any lane:** `DirectMessageDeliveredConfirm`
  (`events.go:205`), `DirectMessageSeen` (`:232`) and `DirectMessageSeenSync`
  (`:244`). The receipt handlers emit them
  (`directmessagedeliveredack/handler.go:138-139`,
  `directmessageseenack/handler.go:141-142`, `:158-159`).
- **`GroupStateChanged`** (`events.go:833`) is a shared group event, not a
  receipt, and is not an inbound lane-table entry.
- Edits, deletes, clears, pin/archive syncs and room join/leave stay in
  `chat` (`providers.go:452-462`).

### 30.3 Cross-lane dependencies

What a receipt handler touches (both handlers have the same shape):
1. **The socket session** (`sessions.Get`,
   `directmessageseenack/handler.go:84`,
   `directmessagedeliveredack/handler.go:84`). It is stored at connect by
   `hello.storeAndRegister` (`internal/interfaces/socketio/hello/hello.go:119`),
   called from `hello.OnConnect` at `handler/registrar.go:179`, before the
   lanes open at `registrar.go:420`. So it exists before any lane runs.
2. **The local echo** (`EmitLocal`, `directmessageseenack/handler.go:94`,
   `directmessagedeliveredack/handler.go:93`), written to this socket only.
3. **The duplicate check** (`chatstateack.Service.Record`,
   `internal/application/service/chatstateack/service.go:59`, called at
   `directmessageseenack/handler.go:112` and
   `directmessagedeliveredack/handler.go:108`). It reads the acking user's
   own row with `GetChatState` (`service.go:91`) under a 250ms deadline
   (`checkTimeout`, `service.go:40`) and fails open (`service.go:93-96`).
4. **Kafka**, through `chatstateack` (`service.go:72-76`): `PublishSeen` /
   `PublishDelivered` of `chatstatepublisher` send the self and peer
   records as one two-record batch
   (`internal/application/service/chatstatepublisher/publisher.go:70-93`).
5. **Fan-out to users** (`RouteToUser`, `directmessageseenack/handler.go:118`,
   `:135`; `directmessagedeliveredack/handler.go:114`).

None of these reads state that a `chat`-lane handler on the same socket
writes. The gateway no longer reads or writes any message-state data in
Redis: it reads chat state only over gRPC (`ChatStateService`) and writes
it only through Kafka (`message-state` topic). Receipts refer to messages
this device *received*, not to messages this socket sent. So no receipt
depends on a send, edit or other `chat` event of the same socket having
run first.

### 30.4 Watermark semantics

- The duplicate check (`advanced`, `chatstateack/service.go:89-104`)
  compares the ack's `msgId` with the cursor of the same kind on the
  user's own row: `MyDeliveredMsgID` for delivered, `MySeenMsgID` for seen
  (`service.go:98-101`). An ack is a duplicate when
  `domainuuid.CompareV7(msgId, cursor) <= 0`, i.e. the `msgId` is at or
  behind the current cursor (`service.go:102`).
- An empty cursor counts as advanced (`service.go:102`), and so does a
  failed check (fail-open, `service.go:93-96`).
- The gateway check is only a filter. message-state-service is the
  authority that keeps cursors monotonic: it never moves one backwards.
- So a receipt is a monotonic watermark: a stale or repeated one is dropped
  after its echo (`directmessagedeliveredack/handler.go:108-110`,
  `directmessageseenack/handler.go:112-114`). Keeping delivered and seen in
  one FIFO lane keeps the order the client sent them, which is what the
  watermark check sees.

### 30.5 Capacity and the burst check

- Both receipts use the `signal` rule: capacity 30, refill 20/s
  (`config/config.{qa,develop,local}.yaml:214-215`), cost 1. The burst is
  30.
- `signal` is shared with other events (`cmd/gateway/providers.go:351`,
  `:371-379`):

  | Event | Constant | Lane |
  |---|---|---|
  | `DIRECT_MESSAGE_DELIVERED_ACK` | `event.DirectMessageDeliveredAck` | `receipt` |
  | `DIRECT_MESSAGE_SEEN_ACK` | `event.DirectMessageSeenAck` | `receipt` |
  | `CHAT_TYPING_START` | `event.ChatTypingStart` | `presence` |
  | `CHAT_TYPING_END` | `event.ChatTypingEnd` | `presence` |
  | `user:presence:update` | `event.UserPresenceUpdate` | `presence` |
  | `HEARTBEAT` | `event.Heartbeat` | `presence` |
  | `app:state` | `event.AppState` | `presence` |

  Lanes from `providers.go:445-450` and `:464-467`.
- They share the rule's *parameters*, not its tokens. The limiter keys every
  bucket by event and user (`bucketKey{event, id, isIP}`,
  `internal/infrastructure/ratelimit/tiered.go:93`; Redis key
  `rl:{event}:u:{userID}`, `:121-130`). So a typing or heartbeat burst does
  not consume receipt tokens, and each receipt event has its own burst of 30.
  The `receipt` lane can therefore receive 30 delivered + 30 seen = 60 events
  in one burst, which still fits 64 (4 slots spare). The burst check is per
  event, so it does not show this sum. The §26.6 benchmark used seen ACKs
  only (a burst of 30).
- The `receipt` lane uses the default `queue_capacity: 100`
  (`config/*.yaml:64`); only `default` has an override (`:65-66`). 30 ≤ 64,
  so the burst check (`providers.go:547-563`) logs no warning, and no
  config change is needed. `queue_capacity_overrides.receipt` is accepted
  (`ParseLane`, `lanes.go:73-80`).
- `TestSocketLanes_BurstCheckLogsNoWarning` checks this with the production
  table and limits, and checks that a `receipt: 8` override produces exactly
  two warnings (one per receipt event).

### 30.6 What did not change

- The lane model: lazy workers, `event_timeout` (20 s), recover, close on
  disconnect, the overloaded ACK, the abandon limit with `on_abandon_limit`
  and `max_pause_multiplier`, and the `socket_lane.paused` gauge. `receipt`
  is one more `lane` in the `Set` array.
- Metrics: no new instrument; the `lane` label gains the value `receipt`
  (§23).
- Handlers, payloads, ACK formats and the client protocol. Auth and
  rate-limit rejection frames are byte-identical
  (`TestLanes_ReceiptRateLimitRejectionUnchanged`,
  `TestLanes_ReceiptAuthRejectionUnchanged`).
- `third_party/` is untouched.

What changed in cost: the worst case grows from 8 to 10 stuck handlers per
socket (§19), and idle heap from 736 B to 864 B per socket (§26.6).

### 30.7 Files

- `internal/interfaces/socketio/lanes/lanes.go`: the `Receipt` constant,
  `All()` and `String()`.
- `cmd/gateway/providers.go`: the two table entries move from `Chat` to
  `Receipt`.
- `internal/infrastructure/config/socketio_config.go`: the lane list in a
  comment.
- Tests: `cmd/gateway/socket_lanes_test.go`,
  `internal/interfaces/socketio/handler/lanes_receipt_test.go` (new),
  `internal/interfaces/socketio/handler/panicguard_test.go` (a test-only
  limiter hook), and a comment in `lanes/lanes_test.go`.
- `bench/directmessage/bench_test.go`: `TestReceiptLaneScenarios` and
  `TestIdleLaneSetHeap`. The existing matrix cells are unchanged.

### 30.8 Tests

In `internal/interfaces/socketio/handler/lanes_receipt_test.go`, through the
real `Install`:
- `TestLanes_ReceiptFIFO_DeliveredBeforeSeenAndSeenWatermarks`: 100
  delivered/seen pairs with random handler delays run in send order.
- `TestLanes_ReceiptsRunWhileChatIsBlocked` and
  `TestLanes_SendsRunWhileReceiptIsBlocked`: isolation in both directions,
  using channels and no sleeps.
- `TestLanes_ChatOrderUnchangedWithReceiptLane`: send/seen/edit interleaved
  over 100 rounds; sends and edits keep their order.
- `TestLanes_DisconnectDropsQueuedReceipts`: queued receipts are dropped on
  disconnect, and goroutines return to baseline.
- `TestLanes_StuckReceiptPausesLaneThenClosesAfterMaxPause`: a stuck receipt
  handler pauses only `receipt` (overloaded ACK, `paused` = 1), while chat
  and presence keep running. The socket closes after the max pause.
- `TestLanes_ReceiptRateLimitRejectionUnchanged` and
  `TestLanes_ReceiptAuthRejectionUnchanged`: the frames are identical with
  lanes on and off.

In `cmd/gateway/socket_lanes_test.go`:
`TestSocketLanes_ReceiptLaneHoldsOnlyDirectChatReceipts` and
`TestSocketLanes_BurstCheckLogsNoWarning`. Existing tests that iterate
`lanes.All()` (for example `TestAbandonLimit_StuckDownstreamKeepsGoroutinesBounded`)
now cover the fifth lane too.
