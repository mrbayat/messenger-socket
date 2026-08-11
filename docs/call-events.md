# Call Events — Backend Reference

Complete reference for the voice/video call-signaling event surface of the socket
gateway. Audience is backend engineers working on the gateway itself: every entry
documents the handler package, the guards it runs, the Redis/gRPC I/O it performs,
what it emits and to whom, and every failure branch.

Authoritative sources, in order of precedence when this document and the code
disagree: the handler packages under `internal/interfaces/socketio/handler/call*`,
the domain types in `internal/domain/call`, and the event-name constants in
`internal/domain/event/events.go`.

---

## 1. Transport and envelope conventions

**Inbound.** Clients send a Socket.IO event whose *name* is the wire event name
(`call:start`, `call:accept`, …) with a single argument carrying the payload. The
`decode` helper in every call handler accepts three argument shapes: a JSON object,
a JSON string (`JSON.stringify`), or `[]byte`. Anything else — including zero
arguments — is a decode failure.

**Outbound.** The gateway never emits on the wire event name. Every server → client
frame goes out on the single fixed Socket.IO channel `message`
(`event.MessageChannel`, emitted in `internal/infrastructure/routing/localdispatch`),
and the actual event type lives *inside* the envelope:

```json
{
  "event": "call:ringing",
  "status": "success",
  "data": { "callRoomId": "0192f3c1-..." }
}
```

The envelope is `response.ResponsePayload[T]` (`internal/domain/response/payload.go`)
with `status` from the four-valued `StatusType` enum (`success` | `error` |
`warning` | `info`). Error frames use the same outer shape with `status: "error"`
and a typed `ErrorPayload` body — see §7.

This is why `call:rejected` and `call:ringing:accepted` can be the same name in both
directions without colliding: inbound is a Socket.IO event name, outbound is a value
inside a `message` frame.

**Delivery primitives.** Two `dispatcher.Dispatcher` methods appear throughout:

| Primitive | Reach | Used for |
| --- | --- | --- |
| `EmitLocal(socketID, payload)` | The originating socket on this node only | Acks and per-request responses. Emitting to a gone socket is a silent no-op, not an error. |
| `RouteToDevice(userID, deviceID, payload)` | All live sessions of one (user, device) pair, cluster-wide | Cross-party and fan-out notifications. Offline device is a harmless no-op. |

No call handler broadcasts to a Socket.IO room. Fan-out is always an explicit
`RouteToDevice` loop over `call:members` (or over the CALL_START envelopes).

---

## 2. Event catalog

Fifteen inbound events (each with a registered handler) and eighteen outbound
events. Three names appear in both directions — `call:rejected`,
`call:ringing:accepted`, and `call:reconnected`.

### Inbound (client → server)

| Event | Handler package | Payload type |
| --- | --- | --- |
| `call:start` | `callstart` | `StartCallPayload` |
| `call:ringing:accepted` | `callringingaccepted` | `RingingAcceptedCallPayload` |
| `call:rejected` | `callreject` | `RejectCallPayload` |
| `call:accept` | `callaccept` | `AcceptCallPayload` |
| `call:join` | `calljoin` | `JoinCallPayload` |
| `call:create:webrtc` | `callcreatewebrtc` | `CreateWebRtcPayload` |
| `call:connect:webrtc` | `callconnectwebrtc` | `ConnectWebRtcPayload` |
| `call:produce` | `callproduce` | `ProducePayload` |
| `call:consume` | `callconsume` | `ConsumePayload` |
| `call:get:producers` | `callgetproducers` | `GetProducersPayload` |
| `call:mute` | `callmute` | `MuteProducerPayload` |
| `call:unmute` | `callunmute` | `UnmuteProducerPayload` |
| `call:status` | `callstatus` | `CallStatusPayload` |
| `call:reconnected` | `callreconnected` | `ReconnectedCallPayload` |
| `call:leaved` | `callleaved` | `EndCallPayload` |

### Outbound (server → client)

| Event | Data type | Target |
| --- | --- | --- |
| `call:ringing` | `StartCallRingingData` | Caller's socket |
| `call:incoming` | `StartCallIncomingData` | Each callee device in the envelopes |
| `call:ringing:accepted` | `CallRoomRef` | Caller's initiating device |
| `call:rejected` | `CallRoomRef`, or `{}` on block | Caller's initiating device / caller's socket |
| `call:accepted` | `CallAcceptedData` | Caller's initiating device **and** the accepting socket |
| `call:join:ack` | `CallJoinAckData` | Joining socket |
| `call:create:webrtc:ack` | `CallCreateWebRtcAckData` | Requesting socket |
| `call:connect:webrtc:ack` | `CallConnectWebRtcAckData` | Requesting socket |
| `call:produce:ack` | `CallProduceAckData` | Producing socket |
| `call:new:producer` | `CallNewProducerData` | Every other call member device |
| `call:consume:ack` | `CallConsumeAckData` | Requesting socket |
| `call:get:producers:ack` | `CallGetProducersAckData` | Requesting socket |
| `call:status:ack` | `CallStatusAckData` | Requesting socket |
| `call:muted` | `CallRoomRef` | Every other call member device |
| `call:unmuted` | `CallRoomRef` | Every other call member device |
| `call:reconnected` | `CallRoomRef` | Every other call member device |
| `call:ended` | `CallEndedData` | Remaining members, or the ringing callee devices |
| `call:notfound` | `CallRoomRef` | Sender's socket |

`call:mute` and `call:unmute` are the only inbound events that send nothing back to
the sender on success — they notify the other members instead.

---

## 3. Call lifecycle

```mermaid
sequenceDiagram
    participant C as Caller
    participant G as Gateway
    participant R as Redis
    participant M as Media (mediasoup)
    participant E as Callee

    C->>G: call:start
    G->>R: SET call:room:{id} (pending, 1h)
    G->>R: HSET call:members:{id} callerDevice
    G-->>C: call:ringing { callRoomId }
    G-->>E: call:incoming (per device, with ciphertext)

    E->>G: call:ringing:accepted
    G-->>C: call:ringing:accepted { callRoomId }

    E->>G: call:accept
    G->>M: CoturnConfig
    G->>R: HSET call:members:{id} calleeDevice
    G-->>C: call:accepted { callRoomId, config }
    G-->>E: call:accepted { callRoomId, config, ciphertext, callerDeviceId }

    C->>G: call:join
    G->>M: CreateRoom
    G-->>C: call:join:ack { routerRtpCapabilities }

    C->>G: call:create:webrtc { direction }
    G->>M: CreateWebRtcTransport
    G-->>C: call:create:webrtc:ack

    C->>G: call:connect:webrtc { dtlsParameters }
    G->>M: ConnectWebRtcTransport
    G-->>C: call:connect:webrtc:ack { connected }

    C->>G: call:produce { kind, rtpParameters }
    G->>M: Produce
    G-->>C: call:produce:ack { producerId }
    G-->>E: call:new:producer { producerId, kind }

    E->>G: call:consume { producerId, rtpCapabilities }
    G->>M: Consume
    G-->>E: call:consume:ack

    C->>G: call:leaved
    G->>M: LeaveRoom
    G->>R: HDEL call:members:{id} leaverDevice
    G-->>E: call:ended { callRoomId, userId }
```

Two things worth internalising about this diagram. First, `call:join` and everything
after it is symmetric — caller and callee run the identical sequence. Second, the
gateway is a pure forwarder for all mediasoup blobs (`routerRtpCapabilities`,
`iceParameters`, `iceCandidates`, `dtlsParameters`, `rtpParameters`,
`rtpCapabilities`): they are opaque strings, never parsed, never logged.

---

## 4. State model

### Redis keys

Both keys are owned exclusively by `callstate.Service`
(`internal/application/service/callstate`); handlers never touch the cache directly.
Key formats live in `internal/application/cache/keys/call_keys.go`.

| Key | Type | TTL | Value |
| --- | --- | --- | --- |
| `call:room:{callRoomId}` | String | 1h (`DefaultCallTTL`) | JSON-encoded `CallSignalingData` |
| `call:members:{callRoomId}` | Hash | 1h sliding (`CallMembersTTL`) | field `deviceId` → value `userId` |

`callRoomId` is a server-generated UUIDv7 (`call.CallRoomIDGenerator`), time-ordered
so it sorts by creation and correlates cleanly in logs.

The TTL is the only garbage collector. There is no explicit delete anywhere in the
call flow — an abandoned room (caller crashed, callee never answered, nobody sent
`call:leaved`) simply ages out after an hour. `AddCallMember` refreshes the members
TTL on every write; `RemoveCallMember` uses `HDEL` and deliberately leaves the TTL
alone, relying on Redis to drop the key when its last field goes.

### `CallSignalingData`

```go
type CallSignalingData struct {
    CallerID       string              // authenticated session, never client-supplied
    CallerDeviceID string
    CalleeID       string
    CallType       CallType            // VOICE | VIDEO
    ChatType       ChatType            // DIRECT | GROUP
    Status         CallStatus          // pending | inprogress | rejected | ended
    Envelopes      []CallStartEnvelope // per-callee-device E2EE ciphertext
}
```

### Membership timeline

Understanding who is in `call:members` at each point matters, because most events
gate on it:

1. `call:start` writes the **caller's** device.
2. `call:accept` writes the **accepting callee's** device.
3. `call:join` writes nothing — it only talks to the media service.
4. `call:leaved` removes the leaver's device.

So between `call:start` and `call:accept`, the callee's ringing devices are *not*
members. That gap is exactly why `call:leaved` has a special target-resolution
branch (§6.13) and why `call:accept` cannot use the member-based guard.

### Guard tiers

Every handler after `call:start` runs one of two access checks, and the choice is
the single most important thing to get right when adding a call event:

| Guard | Assertion | Used by |
| --- | --- | --- |
| `RequireCall` | Room exists | `call:ringing:accepted`, `call:rejected`, `call:accept`, `call:join`, `call:status`, `call:reconnected` |
| `RequireCallMember` | Room exists **and** the sender's `deviceId` is in `call:members` | `call:create:webrtc`, `call:connect:webrtc`, `call:produce`, `call:consume`, `call:get:producers`, `call:mute`, `call:unmute`, `call:leaved` |

The split follows the membership timeline: pre-accept events cannot require
membership because the callee is not a member yet; every media event happens after
accept and therefore can.

Some handlers layer a **status gate** on top:

| Gate | Passes when | Used by |
| --- | --- | --- |
| `AllowsRingingAccepted()` | `pending` | `call:ringing:accepted` |
| `AllowsReject()` | `pending` | `call:rejected` |
| `AllowsAccept()` | `pending` or `inprogress` | `call:accept`, `call:reconnected` |

Status transitions go through `CallStateStore.UpdateCallStatus`, which
read-modify-writes the record and re-applies `DefaultCallTTL`. It rejects an
invalid enum value before any I/O, surfaces `ErrCallNotFound` for a missing room,
and no-ops when the call already has the target status. It is **not** atomic — two
concurrent writers race and the last one wins, so it is not a compare-and-set.

Every status is now reachable: `call:accept` writes `inprogress`, `call:rejected`
writes `rejected`, and `call:leaved` writes `ended`. The only status a call cannot
leave is `pending` by expiry — an unanswered call just ages out on the TTL.

This is also what gives the pending-only gates teeth. A `call:ringing:accepted` or
`call:rejected` arriving after the callee already accepted now collapses to
`call:notfound` instead of overwriting the newer state.

### The `call:notfound` collapse

Every access failure — room missing, room expired, sender is not the callee, sender
is not a member, status gate rejected — produces the **identical** response:

```json
{ "event": "call:notfound", "status": "success", "data": { "callRoomId": "..." } }
```

No reason code, no distinguishing field. This is deliberate: a client must not be
able to probe whether a given `callRoomId` exists, who is party to it, or what phase
it is in. When adding a new failure branch to a call handler, collapse it into this
same response rather than inventing a more informative one.

Note the `status` is `success`, not `error` — `call:notfound` is a normal signalling
outcome built with `response.Success`, not an error envelope.

---

## 5. Handler skeleton

All thirteen handlers share one shape. Read this once and each entry in §6 becomes
just its deltas.

```
Bind()  →  wraps handle() in WithErrorRecovery + wskit.HandleInbound tracing
handle():
  1. decode(args)              → fail: EmitBadRequest, return nil
  2. sessions.Get(socketID)    → fail: return nil silently
  3. validator.Validate(p)     → fail: EmitBadRequest, return nil
  4. RequireCall / RequireCallMember (+ optional status gate)
                               → fail: emit call:notfound, return nil
  5. gRPC / Redis work
  6. emit
```

Four conventions to keep in mind:

**The session `!ok` branch returns `nil` silently.** The auth middleware guarantees
a session entry by the time a handler runs and has already emitted `ACCESS_DENIED`
if not. Emitting again would double-respond.

**Validator errors never reach the wire.** Validators return detailed per-field
errors (composed with `errors.Join`) for server-side diagnostics; the handler
discards the text and emits the categorical `BAD_REQUEST`. This is the security
boundary — validators may be as descriptive as you like precisely because their
output is internal.

**The nil / non-nil return contract.** `handle()` returns `nil` for every *handled*
outcome, including rejections. A non-nil return is reserved for genuinely unexpected
infrastructure failures (Redis transport, gRPC transport), which `WithErrorRecovery`
translates into a generic `INTERNAL_SERVER_ERROR`. The same wrapper catches panics.

**Identity always comes from the session.** No handler trusts a client-supplied
`userId`, `callerId`, or `deviceId`. `session.UserID` and `session.DeviceID` are the
only identity inputs; the call's parties are read back from `CallSignalingData`.
Media-service gRPC calls identify the peer with `session.DeviceID` (`device_id` /
`deviceId` on the wire) — never `userId` — so a second device of the same user is a
distinct mediasoup peer.

---

## 6. Event reference

### 6.1 `call:start` — initiate a call

Package `callstart`. The entry point, and the only call event with a block check, an
ID generator, and no pre-existing room.

**Payload**

```json
{
  "calleeId": "user-uuid",
  "callType": "VOICE",
  "chatType": "DIRECT",
  "envelopes": [
    { "receiverDeviceID": "device-uuid", "ciphertext": "base64..." }
  ]
}
```

**Validation** (`callstartvalidator`) — `calleeId` required; `callType` required and
in `VOICE|VIDEO`; `chatType` required and in `DIRECT|GROUP`; `envelopes` 1–3 entries
(`MinEnvelopesPerCallStart`/`MaxEnvelopesPerCallStart`), each with a non-empty
`receiverDeviceID` ≤ 200 chars and a non-empty, valid-base64 `ciphertext` ≤ 600
chars.

**Flow**

1. Decode, session, validate.
2. **Self-call guard** — `calleeId == session.UserID` → `BAD_REQUEST`. Checked in
   the handler rather than the validator because the validator is pure and has no
   knowledge of the authenticated caller.
3. **Block guard** — `userBlocks.IsBlocked(blockerID: calleeId, blockedID: callerId)`,
   i.e. "has the callee blocked the caller?". Note the argument order.
4. Generate `callRoomId` (UUIDv7).
5. Persist state and record the caller's device, **before** notifying anyone, so any
   follow-up event the caller fires on receiving `call:ringing` can resolve the room.
   `CreateCall` and `AddCallMember` are independent and run concurrently under an
   `errgroup`; either transport error aborts the whole flow with no emits.
6. Emit `call:ringing` to the caller's socket.
7. Emit `call:incoming` per envelope via `RouteToDevice`, each carrying only that
   device's ciphertext.
8. Fire the async, online-gated push notification (§8).

**Outbound to caller** — `call:ringing` with `{ callRoomId }`. Nothing else, because
the caller already knows every other detail of their own call.

**Outbound to each callee device** — `call:incoming` with
`{ callRoomId, callerId, callerDeviceId, callerDisplayName, callType, ciphertext }`.
`callerDisplayName` is sourced from the authenticated caller's
`UserSessionData.DisplayName`. Deliberately absent: `chatType`, timestamp.

**Failure branches**

| Condition | Response |
| --- | --- |
| Decode / validation failure, self-call | `BAD_REQUEST` |
| Callee has blocked the caller | `call:rejected` with **empty** `data` |
| Block-service transport error | `INTERNAL_SERVER_ERROR` |
| Redis write failure | `INTERNAL_SERVER_ERROR` |

Two security details here. The block rejection carries `{}` — no reason, no
`callerId` echo — so the caller cannot distinguish "blocked" from any other
rejection source; block invisibility is preserved. And a block-service *transport
error* fails closed with `INTERNAL_SERVER_ERROR` rather than proceeding, because
placing a call is an intrusive action and the cost of reaching someone who blocked
you outweighs the cost of a failed call attempt.

### 6.2 `call:ringing:accepted` — callee's ring UI accepted

Package `callringingaccepted`. A pre-media signal, distinct from `call:accept`: the
callee's UI has picked up the ring but no media negotiation has begun.

**Payload** `{ "callRoomId": "..." }` — required.

**Guards** `RequireCall` → `AllowsRingingAccepted()` (pending only) → `IsCallee(sender)`.
All three collapse to `call:notfound`.

**Emits** `call:ringing:accepted` with `{ callRoomId }` to the caller's initiating
device via `RouteToDevice(callerId, callerDeviceId)`. Not to the callee, not back to
the sender.

### 6.3 `call:rejected` — callee declines

Package `callreject`.

**Payload** `{ "callRoomId": "..." }` — required.

**Guards** `RequireCall` → `AllowsReject()` (pending only). A decline answers a
*ringing* call, so a call that was already accepted (`inprogress`) or is already
terminal is no longer declinable and collapses to `call:notfound`.

**Flow** `UpdateCallStatus(callRoomId, rejected)` runs **before** the notification.
The ordering is what matters on the failure path: if the status write fails the flow
aborts and the caller is told nothing, so the call keeps ringing and the callee's
retry re-runs everything. The reverse order could tell the caller "declined" while
the server still believed the call was pending. The retry is idempotent —
`RequireCall` still finds the room and `UpdateCallStatus` no-ops once the status is
already `rejected`.

**Emits** `call:rejected` with `{ callRoomId }` to the caller's initiating device.

> **Missing callee check.** Unlike `call:ringing:accepted`, this handler never calls
> `IsCallee`. Its package documentation describes a callee-only gate that the code
> does not implement, so any authenticated user who knows a `callRoomId` can trigger
> a rejection notification to that call's caller. The `callRoomId` is an
> unguessable UUIDv7 and is only ever sent to the two parties, which limits
> practical exposure, but this is a real divergence from the documented contract
> and from the sibling handler.

### 6.4 `call:accept` — callee accepts, TURN handed out

Package `callaccept`. The security-sensitive one: this is where TURN credentials
leave the gateway.

**Payload** `{ "callRoomId": "..." }` — required.

**Guards** `RequireCall` → `AllowsAccept()` (pending or inprogress).

> The handler does **not** verify the sender is the callee, despite its package
> documentation listing that as branch C. Any authenticated user holding a valid
> `callRoomId` can accept the call and receive TURN credentials. Same caveat as
> §6.3 on practical reachability, and the same recommendation: this gap should be
> closed with an `IsCallee` check matching `callringingaccepted`.

**Flow** After the guards, two independent I/O operations run **concurrently** under
an `errgroup`:

- `media.CoturnConfig(deviceId)` — the accepting device's TURN credentials.
- `UpdateCallStatus(callRoomId, inprogress)` — the call is now live.

Either failure aborts before any member record or emit. Then, sequentially: build
the config → `AddCallMember(callRoomId, session.DeviceID, userId)` → dual emit.
`AddCallMember` deliberately stays *after* the group so a Coturn failure never
leaves a member record behind.

The status write is not similarly ordered, so a Coturn failure can leave the call
marked `inprogress` even though the accept did not complete. That partial state is
benign by construction: `AllowsAccept()` admits `inprogress`, so the client's
`call:accept` retry still passes the gate.

**Credential construction**

- `urls` — `parseCoturnURLs` tolerates either shape the media service may return in
  its opaque `urls` string: a JSON array of URL strings is returned as-is; anything
  else (plain URL, non-array JSON, malformed JSON) becomes a single-element slice,
  so the client always gets a non-empty list.
- `credential` — `base64(utf8("username|password"))`, standard encoding with
  padding. Go strings are already UTF-8, so `[]byte(s)` *is* the UTF-8 encoding.

**Dual emit, asymmetric payload**

To the caller's initiating device (`RouteToDevice`):

```json
{ "callRoomId": "...", "config": { "urls": ["turn:..."], "credential": "base64..." } }
```

To the accepting socket (`EmitLocal`), the same plus two callee-only fields:

```json
{
  "callRoomId": "...",
  "config": { "urls": ["turn:..."], "credential": "base64..." },
  "ciphertext": "base64...",
  "callerDeviceId": "device-uuid"
}
```

`ciphertext` is looked up from `CallSignalingData.Envelopes` by the accepting
session's `deviceId`; both fields are `omitempty` so they stay off the caller-side
wire entirely.

**Security** The TURN config is a call-scoped secret and goes to exactly two
targets: the caller's initiating device and the accepting socket. It is emitted with
`EmitLocal` — never to the callee's personal room, which would leak credentials to
the callee's other, non-accepting devices. Coturn username, password, and the
derived credential are never logged.

### 6.5 `call:join` — enter the media room

Package `calljoin`. First contact with the mediasoup router.

**Payload** `{ "callRoomId": "..." }` — required.

**Guards** `RequireCall` only.

**Flow** `media.CreateRoom(roomId: callRoomId, deviceId)` — idempotent on the room id
— then emit the ack. Re-joins are safe.

**Emits** `call:join:ack` with `{ callRoomId, routerRtpCapabilities }` to the joining
socket only. `routerRtpCapabilities` is an opaque JSON string the client feeds to
mediasoup's `device.load()`; only its byte length is logged, never its content,
since it is large and may carry crypto material.

> **Two documented behaviours the code does not implement.** The package
> documentation describes a participant check (caller-or-callee) and a Socket.IO
> room join. Neither is in `handle()`: there is no `IsParticipant` call, and the
> injected `rooms port.RoomJoiner` and `emit port.Emitter` are unused — wired in
> `wire_gen.go` as `deferredNoopRoomJoiner` / `deferredNoopEmitter`. This is
> consistent with the rest of the call surface, which fans out by explicit
> `RouteToDevice` rather than by room broadcast, but the stale doc comment and dead
> dependencies are worth cleaning up.

Note that `call:join` does **not** add the joiner to `call:members`. Membership comes
from `call:start` (caller) and `call:accept` (callee), which is why a party that
never accepted will fail the member-gated media events that follow.

### 6.6 `call:create:webrtc` — obtain a transport

Package `callcreatewebrtc`. First of the two-step WebRTC handshake.

**Payload**

```json
{ "callRoomId": "...", "direction": "send" }
```

`direction` is a closed enum, **lowercase** on the wire (`send` | `recv`) — unlike
`callType`/`chatType`, which are uppercase. Both fields required.

**Guards** `RequireCallMember`.

**Flow** `media.CreateWebRtcTransport(roomId, deviceId, direction)`.

**Emits** `call:create:webrtc:ack` to the requesting socket with the media service's
response forwarded verbatim:

```json
{
  "id": "transport-id",
  "direction": "send",
  "iceParameters": "{...}",
  "iceCandidates": "[...]",
  "dtlsParameters": "{...}"
}
```

The ice/dtls fields are opaque JSON strings; the client parses them.

**Failure branches** An RPC error returns non-nil → `INTERNAL_SERVER_ERROR`. A
*successful* RPC that returns an empty transport id is handled explicitly (log a
distinct warning, emit `INTERNAL_SERVER_ERROR`, return `nil`) so the anomaly is
separable from a transport error in the logs.

### 6.7 `call:connect:webrtc` — complete the handshake

Package `callconnectwebrtc`. Second step: the client returns the DTLS parameters it
generated locally.

**Payload**

```json
{ "transportId": "...", "callRoomId": "...", "dtlsParameters": "{...}" }
```

All three required. `dtlsParameters` is validated only as a non-empty string — the
gateway is a forwarder and DTLS structure is the media service's concern.

**Guards** `RequireCallMember`.

**Flow** `media.ConnectWebRtcTransport(roomId, deviceId, transportId, dtlsParameters)`.

**Emits** `call:connect:webrtc:ack` with `{ connected }` to the requesting socket.

`connected: false` is **forwarded verbatim, not translated into an error**. The
proto's bool result is ambiguous, so the client decides how to handle it.

### 6.8 `call:produce` — publish a stream

Package `callproduce`. The only media event with a fan-out.

**Payload**

```json
{ "transportId": "...", "callRoomId": "...", "kind": "audio", "rtpParameters": "{...}" }
```

All required; `kind` is a closed enum, lowercase (`audio` | `video`).
`rtpParameters` carries SRTP/crypto material — validated only as non-empty, never
parsed, **never logged**.

**Guards** `RequireCallMember`.

**Flow** `media.Produce(roomId, deviceId, transportId, kind, rtpParameters)` → dual
emit.

**Dual emit, and the order matters.** The ack goes to the producer **first**, so the
publisher holds its `producerId` before anyone can consume the stream:

1. `call:produce:ack` → producing socket, `{ producerId }`.
2. `call:new:producer` → every entry from
   `ListCallMembers(callRoomId, exclude: session.DeviceID)` via `RouteToDevice`,
   `{ producerId, kind }`. Exactly two fields — no `senderUserId`, `peerId`, or
   timestamp.

A per-target routing failure is logged and the loop continues; one unreachable
member never aborts the fan-out to the rest.

**Failure branches** Three paths, all producing a generic
`INTERNAL_SERVER_ERROR` for the client but each with a distinct server-side log:

| Path | Handling |
| --- | --- |
| RPC transport error | Return non-nil → recovery wrapper |
| RPC succeeded, `response.error` non-empty | Log the reason, emit, return `nil` |
| RPC succeeded, `producer_id` empty | Log, emit, return `nil` |

The populated-`error`-field-on-a-successful-RPC pattern is a known proto
anti-pattern in the media service; the reason string stays server-side.

### 6.9 `call:consume` — subscribe to a producer

Package `callconsume`. Inverse of produce, and strictly per-consumer — there is no
room broadcast.

**Payload**

```json
{ "producerId": "...", "callRoomId": "...", "rtpCapabilities": "{...}" }
```

All required. There is deliberately **no `kind` field**: the producer's kind
determines the consumer's kind.

**Guards** `RequireCallMember`.

**Flow** `media.Consume(roomId, deviceId, producerId, rtpCapabilities)`.

**Emits** `call:consume:ack` to the requesting socket only:

```json
{ "id": "consumer-id", "producerId": "...", "kind": "audio", "rtpParameters": "{...}" }
```

`CallConsumeAckData` also has an `error,omitempty` field. It is always empty in
practice — a populated error short-circuits to `INTERNAL_SERVER_ERROR` before the
emit — and exists only to mirror the media service's response shape unchanged.

**Failure branches** Same three paths as `call:produce` (RPC error / populated
`error` field / empty consumer id), each with its own log signature.

### 6.10 `call:get:producers` — poll existing producers

Package `callgetproducers`. Mainly for mid-call joiners who missed the live
`call:new:producer` broadcasts.

**Payload** `{ "callRoomId": "..." }` — required.

**Guards** `RequireCallMember`.

**Flow** `media.GetProducers(roomId, deviceId)`.

**Emits** `call:get:producers:ack` to the requesting socket:

```json
{ "producers": [ { "producerId": "...", "peerId": "...", "kind": "audio" } ] }
```

An empty list is a **valid success**, serialised as `[]` and never `null` (the slice
is pre-allocated). `peerId` is forwarded verbatim from the media service — a known
identity-model ambiguity that the gateway deliberately does not infer or transform.

Polling is a recognised anti-pattern here; the intended replacement is a
server-streaming push of producer-added/closed events.

### 6.11 `call:mute` — mute a producer

Package `callmute`. **The muting socket gets no ack** — there is intentionally no
`CallMuteAck` constant, because that client has already updated its own UI. The
other participants are told instead.

**Payload** `{ "producerId": "...", "callRoomId": "..." }` — both required.

**Guards** `RequireCallMember`.

**Flow** `media.MuteProducer(roomId, deviceId, producerId)`, then
`ListCallMembers(callRoomId, session.deviceId)` to resolve the fan-out targets. A
listing error aborts before any fan-out.

**Emits** `call:muted` with `{ callRoomId }` to every member returned by the
listing, via directed routing. The muting device is excluded — it already knows.
Per-target routing failures are logged and the fan-out continues, exactly like
`call:reconnected` (§6.12).

**Failure branches** RPC error → `INTERNAL_SERVER_ERROR` via the wrapper. A
successful RPC reporting `success: false` also emits `INTERNAL_SERVER_ERROR` and
skips the fan-out; since a proto3 bool defaults to `false`, `!GetSuccess()` covers
an absent value too. The bool is never forwarded to the client.

Contrast this with `call:leaved`, which faces the same `success: false` signal and
deliberately proceeds anyway (§6.13).

### 6.11a `call:unmute` — unmute a producer

Package `callunmute`. The exact mirror of `call:mute`: same payload shape, same
guard, same no-ack-to-the-sender contract, same `success: false` handling. Only the
media RPC and the fanned-out event name differ.

**Payload** `{ "producerId": "...", "callRoomId": "..." }` — both required.

**Guards** `RequireCallMember`.

**Flow** `media.UnmuteProducer(roomId, deviceId, producerId)` — the same three fields
`call:mute` sends — then the same `ListCallMembers` fan-out.

**Emits** `call:unmuted` with `{ callRoomId }` to every other call member device.

> **Proto note.** `UnmuteProducerRequest` used to carry only
> `{ producer_id, user_id }`; it now mirrors `MuteProducerRequest` with
> `{ roomId, deviceId, producerId }`. Its field names are camelCase in
> `proto/media/v1/media.proto` — unlike every other message there — because they are
> transcribed verbatim from the media service's own schema. Nothing downstream
> notices: protoc derives the same Go identifiers and JSON names either way, and the
> binary encoding keys off field numbers. The renumbering *is* breaking, though
> (`producer_id` moved from field 1 to 3), so gateway and media service must ship
> together.

**Failure branches** Identical to `call:mute`: an RPC error surfaces as
`INTERNAL_SERVER_ERROR` via the recovery wrapper, and a successful RPC reporting
`success: false` (including the proto3 zero value) logs and emits
`INTERNAL_SERVER_ERROR` without forwarding the bool.

### 6.11b `call:status` — read a call room's current state

Package `callstatus`. A pure gateway read: no media RPC, no Redis write, no
broadcast. Its purpose is recovery — a client that was backgrounded, killed, or
offline asks whether the call it remembers is still alive, and what phase it is
in, before deciding to restore the call UI, keep ringing, or tear down.

**Payload** `{ "callRoomId": "..." }` — required.

**Guards** `RequireCall` → `IsParticipant()` (caller **or** callee).

> **Why not `RequireCallMember`?** Membership is only written on `call:accept`
> (§4), so a member guard would lock out precisely the client that needs this
> event most: a callee device that is still ringing and wants to know whether the
> invite is even alive. The broader caller-OR-callee tier is used instead.
>
> The participant check is not optional, though. Without it any authenticated user
> could walk arbitrary room ids and read back who is calling whom, so a
> non-participant gets the same `call:notfound` as a missing room.

**Flow** Read the record, project it, emit `call:status:ack` to the requesting
socket:

```json
{
  "callType": "VOICE",
  "chatType": "DIRECT",
  "status": "inprogress",
  "callerId": "...",
  "calleeId": "..."
}
```

`callerDeviceId` and `envelopes` are deliberately **withheld** — the envelopes are
per-device E2EE blobs the asker may have no claim to, and the device id is routing
detail no client needs to read back.

**Failure branches** A missing/expired/ended-and-swept room and a non-participant
requester both collapse to `call:notfound` `{ callRoomId }`. A cache transport
failure surfaces as `INTERNAL_SERVER_ERROR` via the recovery wrapper.

> **A terminal status is still readable.** `UpdateCallStatus` re-applies the TTL
> rather than deleting the record (§4), so a `rejected` / `ended` call stays
> queryable until it ages out. That is the point: a client that missed the live
> `call:ended` broadcast learns *why* the call is gone instead of getting a bare
> `call:notfound`.

### 6.12 `call:reconnected` — announce mid-call reconnection

Package `callreconnected`. Same wire name in both directions, like
`call:ringing:accepted`.

**Payload** `{ "callRoomId": "..." }` — required.

**Guards** `RequireCall` → `AllowsAccept()` (pending or inprogress).

**Flow** After the guards, two independent I/O operations run **concurrently** under
an `errgroup`:

- `media.LeaveRoom(roomId, deviceId)` — drops the reconnecting device's stale mediasoup
  peer so the client can re-run the join / transport / produce sequence against a
  clean slate.
- `ListCallMembers(callRoomId, exclude: session.DeviceID)` — resolves the fan-out
  targets.

A transport error in either aborts the whole flow before any fan-out. A
`success: false` from `LeaveRoom` is **logged and ignored**; the flow proceeds, since
the peer is being torn down for a re-join regardless. Same choice as `call:leaved`
(§6.13), the opposite of `call:mute` (§6.11).

The reconnecting device is deliberately **not** removed from `call:members` — it is
still a participant, and the member-gated media events it fires next
(`call:create:webrtc`, `call:produce`, …) must still pass.

**Emits** `call:reconnected` with `{ callRoomId }` to every member returned by the
listing. The reconnecting device is excluded — it already knows. Per-target routing
failures are logged and the fan-out continues.

Note this handler uses `RequireCall`, not `RequireCallMember`, so a party whose
device was dropped from `call:members` can still announce a reconnection.

### 6.13 `call:leaved` — leave the call

Package `callleaved`. Spelled "leaved" per the wire spec, not "left". The
lifecycle-teardown event and the only one whose behaviour depends on call status.

**Payload** `{ "callRoomId": "..." }` — required.

**Guards** `RequireCallMember`.

**Flow**

1. Three independent I/O operations run **concurrently** under an `errgroup`:
   `media.LeaveRoom(roomId, deviceId)`, `RemoveCallMember(callRoomId, deviceId)`, and
   `UpdateCallStatus(callRoomId, ended)`. They touch different backends and keys
   (gRPC, `call:members`, `call:room`) so they cannot interfere. A transport error
   in any of them aborts the whole flow before any fan-out. A partial state (HDEL
   succeeded, gRPC failed) is acceptable — the members TTL cleans up.

   The status write is what makes a leave stick: every follow-up event gated on
   `AllowsAccept()` — `call:accept` and `call:reconnected` — now collapses to
   `call:notfound` rather than resurrecting the call. It does not affect this
   handler's own fan-out, which reads the `callData` snapshot taken by the guard.
2. `LeaveRoom` returning `success: false` is **logged and ignored**; the flow
   proceeds. The user is leaving regardless, and partial media-service state is
   acceptable. This is the deliberate opposite of `call:mute`, which aborts on the
   same signal.
3. Resolve the fan-out targets (below) and emit `call:ended` to each.
4. Fire the async `call:ended` push notification, but only when the call is still
   `pending` **and** the leaver is the original caller (§8).

**Target resolution** — `resolveEndedTargets` branches on status:

| Condition | Targets |
| --- | --- |
| `status == pending` **and** leaver is the caller | One member per `Envelopes[i].receiverDeviceID`, with `UserID` = the persisted `calleeId` |
| Otherwise | `ListCallMembers(callRoomId, exclude: "")` — every remaining member |

The first branch exists because of the membership timeline (§4): when the caller
cancels a still-ringing call, the callee's devices have never been written to
`call:members`, so the envelope device list is the only way to reach them. Empty
`receiverDeviceID` entries are skipped defensively.

In the second branch the exclusion argument is `""` — nothing is excluded — but the
leaver's own device was already removed by the `HDEL` in step 1, so it does not
receive its own `call:ended`. This differs from `call:produce` and
`call:reconnected`, which exclude the sender's device explicitly.

**Emits** `call:ended` with `{ callRoomId, userId }`, where `userId` is the leaver.
Per-target routing failures are logged; the fan-out continues.

> The package documentation says the leaver is *included* in the broadcast so its
> client can tear down its own UI. In the current implementation it is not: the
> `HDEL` removes it from the member list before the fan-out reads it, and the
> handler sends nothing to the originating socket. A leaving client must tear down
> its own UI optimistically rather than waiting for `call:ended`.

**Direct vs group.** The intent recorded in `events.go` is that a `DIRECT` leave
ends the call for both parties while a `GROUP` leave only removes the leaver. The
current handler does not branch on `chatType` — behaviour is identical for both, and
the practical difference falls out of how many members remain.

---

## 7. Error semantics

Every error frame is built by the single centralised responder
`socketerror.Service` (`internal/application/service/socketerror`), which is the
only construction site for error envelopes in the codebase. Each method takes **no
data parameter** — it picks a package-level constant `ErrorPayload` — so no dynamic
per-call content can be injected into an error response.

| Event | Emitted when |
| --- | --- |
| `BAD_REQUEST` | Decode failure, validation failure, self-call |
| `INTERNAL_SERVER_ERROR` | Panic, unexpected non-nil handler return, gRPC/Redis transport failure, media-service response anomaly |
| `ACCESS_DENIED` | Auth middleware: session missing, mismatched, or revoked |

Shape:

```json
{
  "event": "BAD_REQUEST",
  "status": "error",
  "data": { "code": "BAD_REQUEST", "message": "<generic>" }
}
```

`call:notfound` is *not* in this table. It is a normal signalling outcome with
`status: "success"` (§4), not an error envelope.

The through-line across all of these: the client learns the **category** of failure
and nothing more. Validator field errors, Coturn internals, gRPC status details, and
media-service error strings are all logged server-side and stop at the boundary.

---

## 8. Push notifications

Two async, online-gated processors bridge to the notification pipeline for offline
callees. Both share the same contract, mirroring
`directmessage.MessageNotificationProcessor`.

| Processor | Fired by | Condition |
| --- | --- | --- |
| `callincomingnotification` | `call:start`, after the `call:incoming` fan-out | Callee's primary (mobile) device is offline |
| `callendednotification` | `call:leaved`, after the `call:ended` fan-out | Status is `pending` **and** the leaver is the caller **and** the callee's primary device is offline |

**Contract.** `Process` is non-blocking and returns no error. Work runs on the
shared `AsyncRunner` pool under a fresh context derived from the app's long-lived
context — *not* the caller's request context, which would be cancelled the moment
the handler returns. Zero new I/O lands on the handler's stack: both the presence
lookup (one Redis `GET` via `adminOnlineDevice.GetPrimaryDevice`) and the Kafka
publish happen on the worker goroutine.

**Failure policy.** A presence-lookup failure **fails as online** — the notification
is skipped. The reasoning: a false-positive push is user-facing annoyance, while a
suppressed notification just means the user learns about the missed call later.
Publish failures are logged and swallowed. Neither can fail the call flow, and
neither panics. Empty required inputs cause the submission to be dropped before it
is even queued.

**Payloads** (`internal/domain/notification/types.go`):

```json
// call:incoming
{ "senderUserId": "...", "callerDeviceID": "...", "callerDisplayName": "...",
  "callRoomId": "...", "callType": "VOICE", "chatType": "DIRECT",
  "notificationType": "call:incoming" }

// call:ended
{ "callerUserId": "...", "callRoomId": "...", "notificationType": "call:ended" }
```

Note the inconsistent casing of `callerDeviceID` in the `call:incoming` payload
against the `lowerCamelCase` used everywhere else — it is the current wire contract,
so changing it is a breaking change for notification consumers.

---

## 9. Known gaps

Collected from the sections above for anyone picking up work on this surface.

**Missing authorisation checks.** `call:rejected` (§6.3), `call:accept` (§6.4), and
`call:join` (§6.5) all document a party check their handlers never perform. The
`call:accept` gap is the most significant, since it hands out TURN credentials.
`callringingaccepted` has the correct `IsCallee` pattern to copy.

**No terminal cleanup.** Call state is only ever removed by TTL expiry, so a
`rejected` or `ended` room lingers in Redis for up to an hour, and
`UpdateCallStatus` refreshes that hour on every write (§4).

**Stale documentation and dead dependencies in `calljoin`.** The package doc
describes a Socket.IO room join that does not happen; `rooms` and `emit` are wired
to no-op implementations and never used.

**`call:leaved` excludes the leaver** from `call:ended` despite its documentation
saying the opposite (§6.13), and does not branch on `chatType`.

**Polling in `call:get:producers`** should become a server-streaming push of
producer-added/closed events (§6.10).

**No explicit cleanup.** Call state is only ever removed by TTL expiry; there is no
delete path on any terminal event.
