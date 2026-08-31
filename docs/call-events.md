# Call Events — Complete Reference

Voice/video call signalling on this socket gateway. Read this document end to
end to understand every call event: who sends it, what JSON it carries, what
the server does, and what comes back.

**Audience.** Backend engineers and anyone wiring a client against the call
surface.

**Source of truth** (if this file and the code disagree):

1. Handlers under `internal/interfaces/socketio/handler/call*`
2. Domain types in `internal/domain/call`
3. Event-name constants in `internal/domain/event/events.go`

---

## 1. How events travel

### Inbound (client → server)

The client emits a Socket.IO event whose **name** is the wire name
(`call:start`, `call:accept`, …) with **one argument**: the JSON payload.

Every call handler's `decode` accepts:

- a JSON object
- a JSON string (`JSON.stringify`)
- `[]byte`

Zero arguments, or anything that does not unmarshal, is a decode failure →
`BAD_REQUEST`.

All call events require an authenticated socket session. Identity
(`userId`, `deviceId`, `displayName`) is **never** taken from the payload; it
comes from `UserSessionData`.

### Outbound (server → client)

The gateway never emits on the call event name as a Socket.IO event. Every
server → client frame goes out on the fixed channel `message`
(`event.MessageChannel`). The real event type lives **inside** the envelope:

```json
{
  "event": "call:ringing",
  "status": "success",
  "data": { "callRoomId": "0192f3c1-..." }
}
```

Envelope type: `response.ResponsePayload[T]`. `status` is one of
`success` | `error` | `warning` | `info`.

This is why `call:rejected`, `call:ringing:accepted`, and `call:reconnected`
can be the same string in both directions without colliding: inbound is a
Socket.IO event **name**; outbound is `envelope.event` inside a `message`
frame.

### Delivery

No call handler broadcasts to a Socket.IO room. Fan-out is always an explicit
loop.

| Primitive | Reach | Typical use |
| --- | --- | --- |
| `EmitLocal(socketID, payload)` | The originating socket on this node | Acks and per-request replies. A gone socket is a silent no-op. |
| `RouteToDevice(userID, deviceID, payload)` | All live sessions of that `(user, device)` pair, cluster-wide | Cross-party and member fan-out. Offline device is a harmless no-op. |

---

## 2. Enums (closed sets)

| Field | Wire values | Notes |
| --- | --- | --- |
| `callType` | `VOICE`, `VIDEO` | Uppercase |
| `chatType` | `DIRECT`, `GROUP` | Uppercase. Group fan-out of multiple callees is not implemented; `GROUP` is accepted on `call:start` but leave/end behaviour does not branch on it. |
| `status` (room) | `pending`, `inprogress`, `rejected`, `ended` | `rejected` / `ended` are terminal |
| `direction` | `send`, `recv` | **Lowercase** (unlike callType) |
| `kind` | `audio`, `video` | **Lowercase** |

Opaque strings the gateway **forwards and never parses or logs**:
`ciphertext`, `routerRtpCapabilities`, `iceParameters`, `iceCandidates`,
`dtlsParameters`, `rtpParameters`, `rtpCapabilities`.

---

## 3. Event catalog

**16 inbound** events (each has a registered handler) and **19 outbound**
events. Three names are dual-direction: `call:rejected`,
`call:ringing:accepted`, `call:reconnected`.

### 3.1 Inbound → what the server emits on success

| Client sends | Payload type | Success outbound | Target |
| --- | --- | --- | --- |
| `call:start` | `StartCallPayload` | `call:ringing` | Caller's socket |
| | | `call:incoming` | Each callee device in `envelopes` |
| `call:ringing:accepted` | `{ callRoomId }` | `call:ringing:accepted` | Caller's initiating device |
| `call:rejected` | `{ callRoomId }` | `call:rejected` `{ callRoomId }` | Caller's initiating device |
| `call:accept` | `{ callRoomId }` | `call:accepted` | Caller's initiating device **and** accepting socket (asymmetric data) |
| `call:join` | `{ callRoomId }` | `call:join:ack` | Joining socket |
| `call:join:with-webrtc` | `{ callRoomId }` | `call:join:with-webrtc:ack` | Joining socket |
| `call:create:webrtc` | `{ callRoomId, direction }` | `call:create:webrtc:ack` | Requesting socket |
| `call:connect:webrtc` | `{ transportId, callRoomId, dtlsParameters }` | `call:connect:webrtc:ack` | Requesting socket |
| `call:produce` | `{ transportId, callRoomId, kind, rtpParameters }` | `call:produce:ack` | Producing socket |
| | | `call:new:producer` | Every **other** call member device |
| `call:consume` | `{ producerId, callRoomId, rtpCapabilities }` | `call:consume:ack` | Requesting socket |
| `call:set:preferred:layers` | `{ callRoomId, consumerId, spatialLayer, temporalLayer? }` | `call:set:preferred:layers:ack` | Requesting socket |
| `call:get:producers` | `{ callRoomId }` | `call:get:producers:ack` | Requesting socket |
| `call:mute` | `{ producerId, callRoomId }` | `call:muted` `{ callRoomId }` | Every **other** call member (no ack to sender) |
| `call:unmute` | `{ producerId, callRoomId }` | `call:unmuted` `{ callRoomId }` | Every **other** call member (no ack to sender) |
| `call:status` | `{ callRoomId }` | `call:status:ack` | Requesting socket |
| `call:reconnected` | `{ callRoomId }` | `call:reconnected` `{ callRoomId }` | Every **other** call member |
| `call:leaved` | `{ callRoomId }` | `call:ended` `{ callRoomId, userId }` | Remaining members, or ringing callee devices if the caller cancelled while pending |

### 3.2 Outbound-only / shared failure

| Event | Data | When |
| --- | --- | --- |
| `call:notfound` | `{ callRoomId }` | Access failure (missing room, wrong party, bad status, not a member). `status: "success"` — not an error envelope. |
| `call:rejected` with empty `data` | `{}` | `call:start` when the callee has blocked the caller (no room created). |

`call:mute` / `call:unmute` are the only inbound events that send **nothing
back to the sender** on success.

---

## 4. Typical client sequence (happy path)

Both parties are authenticated. After ringing, **caller and callee run the
same media steps**.

```
1.  Caller  → call:start
              ← call:ringing          { callRoomId }
    Callee  ← call:incoming           { callRoomId, callerId, callerDeviceId,
                                        callerDisplayName, callType, ciphertext }

2.  Callee  → call:ringing:accepted   { callRoomId }     (optional, UI picked up the ring)
    Caller  ← call:ringing:accepted   { callRoomId }

3.  Callee  → call:accept             { callRoomId }
    Caller  ← call:accepted           { callRoomId, config }
    Callee  ← call:accepted           { callRoomId, config, ciphertext, callerDeviceId }

4.  Each party → call:join            { callRoomId }
               ← call:join:ack        { callRoomId, routerRtpCapabilities }
                 (feed routerRtpCapabilities to mediasoup device.load())

   **or (1 round-trip, preferred for new clients)**
   Each party → call:join:with-webrtc { callRoomId }
              ← call:join:with-webrtc:ack
                { callRoomId, routerRtpCapabilities,
                  sendTransport, recvTransport, existingProducers }

5.  Each party → call:create:webrtc   { callRoomId, direction: "send" | "recv" }
               ← call:create:webrtc:ack  { id, direction, iceParameters, iceCandidates, dtlsParameters }
                 (skip this step if the client used call:join:with-webrtc)

6.  Each party → call:connect:webrtc  { transportId, callRoomId, dtlsParameters }
               ← call:connect:webrtc:ack { connected }

7.  Publisher → call:produce          { transportId, callRoomId, kind, rtpParameters }
              ← call:produce:ack      { producerId }
    Others    ← call:new:producer     { producerId, kind }

8.  Listener  → call:consume          { producerId, callRoomId, rtpCapabilities }
              ← call:consume:ack      { id, producerId, kind, rtpParameters }

8b. Listener  → call:set:preferred:layers  { callRoomId, consumerId, spatialLayer, temporalLayer? }
              ← call:set:preferred:layers:ack  { success, spatialLayer, temporalLayer }
                (optional; caps adaptive ceiling on media-service — no layers-changed push)

9.  Anyone    → call:mute / call:unmute   { producerId, callRoomId }
    Others    ← call:muted / call:unmuted { callRoomId }

10. Anyone    → call:leaved           { callRoomId }
    Others    ← call:ended            { callRoomId, userId }
```

**Recovery / extras**

| Situation | Event |
| --- | --- |
| Client was backgrounded and must know if the call still exists | `call:status` → `call:status:ack` |
| Media path dropped mid-call; client will re-join / re-produce | `call:reconnected` → others get `call:reconnected` |
| Mid-call joiner missed `call:new:producer` | `call:get:producers` → `call:get:producers:ack` (also returned on `call:join:with-webrtc:ack.existingProducers`) |
| Callee declines while still ringing | `call:rejected` → caller gets `call:rejected` `{ callRoomId }` |
| Caller hangs up while still ringing | `call:leaved` → callee devices get `call:ended` (from envelopes) |

---

## 5. Lifecycle diagrams

### 5.1 Happy path

```mermaid
sequenceDiagram
    participant C as Caller
    participant G as Gateway
    participant R as Redis
    participant M as Media
    participant E as Callee

    C->>G: call:start
    G->>R: SET call:room (pending)
    G->>R: HSET call:members callerDevice
    G-->>C: call:ringing { callRoomId }
    G-->>E: call:incoming { …, callerDisplayName, ciphertext }

    E->>G: call:ringing:accepted
    G-->>C: call:ringing:accepted { callRoomId }

    E->>G: call:accept
    G->>M: CoturnConfig(deviceId)
    G->>R: status = inprogress
    G->>R: HSET call:members calleeDevice
    G-->>C: call:accepted { callRoomId, config }
    G-->>E: call:accepted { callRoomId, config, ciphertext, callerDeviceId }

    Note over C,E: Both sides now run join → webrtc → produce/consume

    C->>G: call:join
    G->>M: CreateRoom(roomId, deviceId)
    G-->>C: call:join:ack { routerRtpCapabilities }

    C->>G: call:produce
    G->>M: Produce(roomId, deviceId, …)
    G-->>C: call:produce:ack { producerId }
    G-->>E: call:new:producer { producerId, kind }

    E->>G: call:consume
    G->>M: Consume(roomId, deviceId, …)
    G-->>E: call:consume:ack

    C->>G: call:leaved
    G->>M: LeaveRoom(roomId, deviceId)
    G->>R: HDEL members + status = ended
    G-->>E: call:ended { callRoomId, userId }
```

### 5.2 Status machine

```mermaid
stateDiagram-v2
    [*] --> pending: call:start
    pending --> inprogress: call:accept
    pending --> rejected: call:rejected
    pending --> ended: call:leaved
    inprogress --> ended: call:leaved
    rejected --> [*]: TTL expiry (~1h)
    ended --> [*]: TTL expiry (~1h)
```

`pending` with no answer also ages out on TTL (no explicit timeout event).

---

## 6. State model

### Redis

Owned only by `callstate.Service`. Handlers never talk to Redis directly.

| Key | Type | TTL | Value |
| --- | --- | --- | --- |
| `call:room:{callRoomId}` | String | 1h (`DefaultCallTTL`) | JSON `CallSignalingData` |
| `call:members:{callRoomId}` | Hash | 1h sliding (`CallMembersTTL`) | field `deviceId` → value `userId` |

`callRoomId` is a server-generated UUIDv7.

There is **no delete**. Abandoned rooms expire. `AddCallMember` refreshes the
members TTL; `RemoveCallMember` is `HDEL` and leaves the TTL alone.
`UpdateCallStatus` re-applies the room TTL, so a `rejected` / `ended` room
stays readable until it ages out — that is how `call:status` can still tell a
late client *why* the call is gone.

### `CallSignalingData`

```go
CallerID, CallerDeviceID, CalleeID
CallType   // VOICE | VIDEO
ChatType   // DIRECT | GROUP
Status     // pending | inprogress | rejected | ended
Envelopes  // [{ receiverDeviceID, ciphertext }, …]  // 1–3 callee devices
```

### Who is a member?

| Moment | `call:members` contains |
| --- | --- |
| After `call:start` | Caller's device only |
| After `call:accept` | Caller + accepting callee device |
| `call:join` | Unchanged (media only) |
| After `call:leaved` | Leaver's device removed |

Ringing callee devices are **not** members. That is why:

- `call:accept` / `call:ringing:accepted` / `call:rejected` / `call:status`
  cannot use the member guard
- `call:leaved` while still `pending` (caller cancel) fans out using
  **envelopes**, not the members hash

### Access guards

Every handler after `call:start` uses one of these. Failures all become
`call:notfound` `{ callRoomId }` (same shape, no reason).

| Guard | Assertion | Used by |
| --- | --- | --- |
| `RequireCall` | Room exists | `call:ringing:accepted`, `call:rejected`, `call:accept`, `call:join`, `call:join:with-webrtc`, `call:status`, `call:reconnected` |
| `RequireCallMember` | Room exists **and** sender `deviceId` is in `call:members` | `call:create:webrtc`, `call:connect:webrtc`, `call:produce`, `call:consume`, `call:set:preferred:layers`, `call:get:producers`, `call:mute`, `call:unmute`, `call:leaved` |

Status gates on top of `RequireCall`:

| Gate | Passes when | Used by |
| --- | --- | --- |
| `AllowsRingingAccepted()` | `pending` | `call:ringing:accepted` |
| `AllowsReject()` | `pending` | `call:rejected` |
| `AllowsAccept()` | `pending` or `inprogress` | `call:accept`, `call:reconnected` |

`call:status` additionally requires `IsParticipant()` (caller **or** callee).
`call:ringing:accepted` additionally requires `IsCallee()`.

### The `call:notfound` collapse

Missing room, expired room, wrong party, not a member, status gate failed —
all produce:

```json
{ "event": "call:notfound", "status": "success", "data": { "callRoomId": "..." } }
```

No reason code. Clients must not be able to probe whether a room exists or
who is on it. Note `status` is `"success"`: this is signalling, not an error
envelope.

### Identity and media peers

- Payload never supplies `callerId` / `userId` / `deviceId`.
- Session: `session.UserID`, `session.DeviceID`, `session.DisplayName`.
- Media gRPC identifies the mediasoup peer with **`deviceId`**
  (`device_id` / `deviceId` on `media.proto`), not `userId`. A second device
  of the same user is a distinct media peer.

---

## 7. Handler skeleton (all 15 handlers)

```
Bind()  →  WithErrorRecovery + wskit.HandleInbound
handle():
  1. decode(args)           → BAD_REQUEST, return nil
  2. sessions.Get(socketID) → nil silently (auth already emitted ACCESS_DENIED)
  3. validator.Validate(p)  → BAD_REQUEST, return nil
  4. RequireCall / RequireCallMember (+ optional status / party gate)
                            → call:notfound, return nil
  5. gRPC / Redis
  6. emit
```

- Validator error text never reaches the wire (categorical `BAD_REQUEST`).
- `handle()` returns `nil` for every handled outcome. Non-nil is only
  unexpected I/O (Redis/gRPC), which becomes `INTERNAL_SERVER_ERROR`.
- Panics are caught by the same wrapper.

---

## 8. Event reference

### 8.1 `call:start` — initiate a call

Package `callstart`. Only event with a block check, an ID generator, and no
pre-existing room.

**Inbound**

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

Validation: `calleeId` required; `callType` `VOICE|VIDEO`; `chatType`
`DIRECT|GROUP`; `envelopes` 1–3 items; each `receiverDeviceID` non-empty ≤ 200
chars; each `ciphertext` non-empty valid base64 ≤ 600 chars.

**Flow**

1. Decode, session, validate.
2. Self-call (`calleeId == session.UserID`) → `BAD_REQUEST`.
3. Block check: `IsBlocked(blocker=calleeId, blocked=callerId)`. Transport
   error → `INTERNAL_SERVER_ERROR` (fail closed).
4. Generate `callRoomId` (UUIDv7).
5. Concurrent: `CreateCall` + `AddCallMember(caller device)`. Either I/O error
   aborts with no emits.
6. `call:ringing` to caller.
7. `call:incoming` per envelope via `RouteToDevice`.
8. Async push if callee's primary (mobile) device is offline (§10).

**Outbound to caller** — `call:ringing`

```json
{ "callRoomId": "..." }
```

**Outbound to each callee device** — `call:incoming`

```json
{
  "callRoomId": "...",
  "callerId": "...",
  "callerDeviceId": "...",
  "callerDisplayName": "...",
  "callType": "VOICE",
  "ciphertext": "base64..."
}
```

`callerDisplayName` is `session.DisplayName`. Absent on purpose: `chatType`,
timestamp.

**Failures**

| Condition | Response |
| --- | --- |
| Decode / validation / self-call | `BAD_REQUEST` |
| Callee has blocked the caller | `call:rejected` with empty `data` (`{}`) — no reason, no `callerId` |
| Block-service transport error | `INTERNAL_SERVER_ERROR` |
| Redis write failure | `INTERNAL_SERVER_ERROR` |

---

### 8.2 `call:ringing:accepted` — ring UI picked up (pre-media)

Package `callringingaccepted`. Distinct from `call:accept`: UI accepted the
ring; no TURN, no membership write.

**Inbound** `{ "callRoomId": "..." }`

**Guards** `RequireCall` → `AllowsRingingAccepted()` (`pending`) →
`IsCallee(sender)`. All three → `call:notfound`.

**Emits** `call:ringing:accepted` `{ callRoomId }` to the caller's initiating
device (`RouteToDevice(callerId, callerDeviceId)`). Not to the callee.

---

### 8.3 `call:rejected` — callee declines

Package `callreject`.

**Inbound** `{ "callRoomId": "..." }`

**Guards** `RequireCall` → `AllowsReject()` (`pending` only). Already accepted
or terminal → `call:notfound`.

**Flow** `UpdateCallStatus(callRoomId, rejected)` **before** notifying the
caller. If the write fails, the caller is not told "declined" while the
server still thinks the call is pending. Retry is idempotent once status is
`rejected`.

**Emits** `call:rejected` `{ callRoomId }` to the caller's initiating device.

> The handler does **not** call `IsCallee`. Any authenticated user who knows
> the UUIDv7 `callRoomId` can trigger the decline notification. Practical
> exposure is limited because the id is only sent to the two parties.
> `call:ringing:accepted` has the correct callee check to copy.

---

### 8.4 `call:accept` — accept + TURN credentials

Package `callaccept`. This is where TURN leaves the gateway.

**Inbound** `{ "callRoomId": "..." }`

**Guards** `RequireCall` → `AllowsAccept()` (`pending` or `inprogress`).

> The handler does **not** verify `IsCallee`. Same practical limit as §8.3;
> this gap matters more because TURN credentials are handed out.

**Flow** Concurrent under `errgroup`:

- `media.CoturnConfig(deviceId)` — accepting **device's** TURN pair
- `UpdateCallStatus(callRoomId, inprogress)`

Then: build config → `AddCallMember(session.DeviceID, userId)` → dual emit.
Member write stays **after** the group so a Coturn failure never leaves a
member behind. A Coturn failure *can* leave status `inprogress`; that is
intentional so a retry still passes `AllowsAccept()`.

**Credential construction**

- `urls` — if Coturn's opaque `urls` string is a JSON array of strings, use
  it; otherwise wrap as a one-element list.
- `credential` — `base64(utf8("username|password"))` (standard encoding with
  padding). Username/password are never logged.

**Dual emit (asymmetric)**

To the **caller's** initiating device:

```json
{
  "callRoomId": "...",
  "config": { "urls": ["turn:..."], "credential": "base64..." }
}
```

To the **accepting socket** (`EmitLocal`), same plus callee-only fields
(`omitempty` on the caller side):

```json
{
  "callRoomId": "...",
  "config": { "urls": ["turn:..."], "credential": "base64..." },
  "ciphertext": "base64...",
  "callerDeviceId": "device-uuid"
}
```

`ciphertext` is looked up from `Envelopes` by the accepting session's
`deviceId`. TURN goes only to these two targets — never to the callee's
other devices.

---

### 8.5 `call:join` — enter the media room

Package `calljoin`. First contact with mediasoup.

**Inbound** `{ "callRoomId": "..." }`

**Guards** `RequireCall` only (no member check, no `IsParticipant` in code).

**Flow** `media.CreateRoom(roomId, deviceId)` — idempotent on room id — then
ack. Re-joins are safe. Does **not** write `call:members`.

**Emits** `call:join:ack`

```json
{
  "callRoomId": "...",
  "routerRtpCapabilities": "{...}"
}
```

Only byte length of capabilities is logged.

> Package comments still mention a Socket.IO room join and a participant
> check. Neither runs. Fan-out is `RouteToDevice`, not rooms.

---

### 8.5a `call:join:with-webrtc` — join + both transports (additive)

Package `calljoinwithwebrtc`. **Does not replace** `call:join` or
`call:create:webrtc`. Old clients keep the three-event path.

**Inbound** `{ "callRoomId": "..." }` — no `direction`; both send and recv
are always created.

**Guards** `RequireCall` (same as `call:join`, not `RequireCallMember`).

**Flow**

1. `media.CreateRoom(roomId, deviceId)` — must finish first (Router).
2. Concurrent `errgroup`: `CreateWebRtcTransport(..., send)` and
   `(..., recv)`.
3. `GetProducers` — **non-fatal**. Failure → `existingProducers: []`.
4. Ack to the joining socket only.

On any transport failure (RPC error or empty id): `LeaveRoom` cleanup,
then `INTERNAL_SERVER_ERROR`. CreateRoom failure does **not** call
LeaveRoom.

**Emits** `call:join:with-webrtc:ack`

```json
{
  "callRoomId": "...",
  "routerRtpCapabilities": "{...}",
  "sendTransport": {
    "id": "...",
    "iceParameters": "{...}",
    "iceCandidates": "[...]",
    "dtlsParameters": "{...}"
  },
  "recvTransport": { "id": "...", "iceParameters": "{...}", "iceCandidates": "[...]", "dtlsParameters": "{...}" },
  "existingProducers": [{ "producerId": "...", "peerId": "...", "kind": "audio" }]
}
```

`existingProducers` is the same item shape as `call:get:producers:ack`
(`peerId` from media proto, never null — empty room is `[]`). ICE/DTLS/RTP
blobs are never logged.

**Idempotency.** CreateRoom is idempotent. CreateWebRtcTransport is not —
retry creates extra transports (same as calling `call:create:webrtc`
twice). Media `MAX_TRANSPORTS_PER_PEER` + periodic cleanup bound growth.

**Reconnect.** Client still sends `call:reconnected` first (LeaveRoom stale
peer). Then `call:join:with-webrtc` returns a fresh peer, both transports,
and other peers' producers so the client can skip `call:get:producers`.
`call:connect:webrtc` / `call:produce` / `call:consume` stay separate.

---

### 8.6 `call:create:webrtc` — obtain a transport

Package `callcreatewebrtc`.

**Inbound** `{ "callRoomId": "...", "direction": "send" }` — `direction` is
`send` | `recv` (lowercase).

**Guards** `RequireCallMember`.

**Flow** `media.CreateWebRtcTransport(roomId, deviceId, direction)`.

**Emits** `call:create:webrtc:ack`

```json
{
  "id": "transport-id",
  "direction": "send",
  "iceParameters": "{...}",
  "iceCandidates": "[...]",
  "dtlsParameters": "{...}"
}
```

**Failures** RPC error → `INTERNAL_SERVER_ERROR`. Successful RPC with empty
transport id → log a distinct warning, emit `INTERNAL_SERVER_ERROR`, return
`nil` (separable from transport errors in logs).

---

### 8.7 `call:connect:webrtc` — DTLS handshake

Package `callconnectwebrtc`.

**Inbound**

```json
{
  "callRoomId": "...",
  "transports": [
    { "transportId": "send-id", "dtlsParameters": "{...}" },
    { "transportId": "recv-id", "dtlsParameters": "{...}" }
  ]
}
```

Exactly two transports (send + recv). Each `transportId` and
`dtlsParameters` required; `dtlsParameters` is only checked non-empty;
transport ids must be distinct.

**Guards** `RequireCallMember`.

**Flow** two concurrent
`media.ConnectWebRtcTransport(roomId, deviceId, transportId, dtlsParameters)`
RPCs (one per inbound transport).

**Emits** `call:connect:webrtc:ack`

```json
{
  "transports": [
    { "transportId": "send-id", "connected": true },
    { "transportId": "recv-id", "connected": true }
  ]
}
```

`connected: false` is **forwarded, not turned into an error**. The client
decides. Any RPC failure → `INTERNAL_SERVER_ERROR`.

---

### 8.8 `call:produce` — publish a stream

Package `callproduce`.

**Inbound**

```json
{
  "transportId": "...",
  "callRoomId": "...",
  "kind": "audio",
  "rtpParameters": "{...}"
}
```

`kind` is `audio` | `video`. `rtpParameters` is never parsed or logged.

**Guards** `RequireCallMember`.

**Flow** `media.Produce(roomId, deviceId, transportId, kind, rtpParameters)`.

**Emits (order matters)**

1. `call:produce:ack` to producer: `{ "producerId": "..." }`
2. `call:new:producer` to every other member
   (`ListCallMembers` excluding sender device): `{ "producerId": "...", "kind": "audio" }`

Per-target route failures are logged; the loop continues.

**Failures** (all look like `INTERNAL_SERVER_ERROR` to the client):

| Path | Handling |
| --- | --- |
| RPC transport error | Return non-nil → recovery wrapper |
| RPC ok, `response.error` non-empty | Log reason, emit, return `nil` |
| RPC ok, empty `producer_id` | Log, emit, return `nil` |

The string `error` field on a successful RPC is a media-proto anti-pattern;
the string stays server-side.

---

### 8.9 `call:consume` — subscribe to a producer

Package `callconsume`. No fan-out.

**Inbound** `{ "producerId": "...", "callRoomId": "...", "rtpCapabilities": "{...}" }`

No `kind` field — the producer's kind determines the consumer's kind.

**Guards** `RequireCallMember`.

**Flow** `media.Consume(roomId, deviceId, producerId, rtpCapabilities)`.

**Emits** `call:consume:ack`

```json
{
  "id": "consumer-id",
  "producerId": "...",
  "kind": "audio",
  "rtpParameters": "{...}"
}
```

`error` exists on the Go struct with `omitempty` and is always empty on the
wire (a populated media error short-circuits to `INTERNAL_SERVER_ERROR`).

**Failures** Same three paths as produce (RPC / `error` field / empty id).

---

### 8.10 `call:set:preferred:layers` — preferred consumer layers

Package `callsetpreferredlayers`. No fan-out (same as consume: other
participants do not need this).

**Inbound**

```json
{
  "callRoomId": "...",
  "consumerId": "...",
  "spatialLayer": 1,
  "temporalLayer": 0
}
```

| Field | Required | Notes |
| --- | --- | --- |
| `callRoomId` | yes | Same as other call events |
| `consumerId` | yes | From `call:consume:ack` `id` (not producerId) |
| `spatialLayer` | yes | Integer; **`0` is valid** (low RID). Missing → `BAD_REQUEST` |
| `temporalLayer` | no | Integer if present (**`0` is valid**). Omit = do not send proto field |

`userId` / `deviceId` come from the authenticated session, never the payload.

**Guards** `RequireCallMember`.

**Flow** `media.SetConsumerPreferredLayers(roomId, deviceId, consumerId, spatialLayer, temporalLayer?)`.
This sets the **adaptive ceiling** on media-service; it does **not** disable
hysteresis. Adaptive switches stay server-side — there is **no**
`call:consumer:layers:changed` (or any layers push event). Clients inspect
rid / bitrate / packetsLost / framesDecoded via WebRTC `getStats()`; the
gateway does not expose a stats socket event.

**Emits** `call:set:preferred:layers:ack` to the requesting socket only:

```json
{
  "success": true,
  "spatialLayer": 1,
  "temporalLayer": 0
}
```

Proto3 ack `temporalLayer` is `0` when the media service omitted temporal
(same limitation as media-service Phase 2). Clients that omitted
`temporalLayer` on the request should **not** treat ack `0` as “pinned to
temporal 0”.

**Failures**

| Condition | Behaviour |
| --- | --- |
| Decode / validation | `BAD_REQUEST` |
| Not a call member | `call:notfound` `{ callRoomId }` |
| RPC transport error | Return non-nil → recovery wrapper → `INTERNAL_SERVER_ERROR` |
| RPC ok, `success: false` | Log server-side, `INTERNAL_SERVER_ERROR`, return `nil` |

---

### 8.11 `call:get:producers` — poll existing producers

Package `callgetproducers`. For clients that missed live `call:new:producer`.

**Inbound** `{ "callRoomId": "..." }`

**Guards** `RequireCallMember`.

**Flow** `media.GetProducers(roomId, deviceId)`.

**Emits** `call:get:producers:ack`

```json
{
  "producers": [
    { "producerId": "...", "peerId": "...", "kind": "audio" }
  ]
}
```

Empty list is valid and serialised as `[]`, never `null`. `peerId` is
forwarded unchanged from the media service (identity model is media-owned;
with the current proto it is typically the producing **device**).

---

### 8.12 `call:mute` — mute a producer

Package `callmute`. **No ack to the muting socket.**

**Inbound** `{ "producerId": "...", "callRoomId": "..." }`

**Guards** `RequireCallMember`.

**Flow** `media.MuteProducer(roomId, deviceId, producerId)`. On
`success: false` (including proto3 default false) → `INTERNAL_SERVER_ERROR`,
no fan-out. Then `ListCallMembers` excluding the muting device.

**Emits** `call:muted` `{ "callRoomId": "..." }` to every other member.
Per-target failures are logged; the loop continues.

Opposite of `call:leaved` on `success: false`: mute **aborts**, leave
**proceeds**.

---

### 8.13 `call:unmute` — unmute a producer

Package `callunmute`. Mirror of mute.

**Inbound** `{ "producerId": "...", "callRoomId": "..." }`

**Guards** `RequireCallMember`.

**Flow** `media.UnmuteProducer(roomId, deviceId, producerId)` then the same
member listing.

**Emits** `call:unmuted` `{ "callRoomId": "..." }` to every other member.

`UnmuteProducerRequest` in `media.proto` uses camelCase field names
(`roomId`, `deviceId`, `producerId`); Go identifiers and JSON names match
snake_case siblings.

---

### 8.13b `call:mute:toggle` — mute or unmute in one event

Package `callmutetoggle`. Combines `call:mute` and `call:unmute`.
**No ack to the requesting socket.**

**Inbound**

```json
{
  "producerId": "...",
  "callRoomId": "...",
  "muted": true
}
```

`muted` is required (`true` | `false`). Missing → `BAD_REQUEST`.

**Guards** `RequireCallMember`.

**Flow**
- `muted: true` → `media.MuteProducer(...)` then fan-out `call:muted`
- `muted: false` → `media.UnmuteProducer(...)` then fan-out `call:unmuted`

On `success: false` → `INTERNAL_SERVER_ERROR`, no fan-out.

**Emits** `call:muted` or `call:unmuted` `{ "callRoomId": "..." }` to every
other member (requesting device excluded).

---

### 8.14 `call:status` — read current room state

Package `callstatus`. Pure gateway read: no media RPC, no Redis write.

Use when a client was backgrounded/killed and must decide: restore UI, keep
ringing, or tear down.

**Inbound** `{ "callRoomId": "..." }`

**Guards** `RequireCall` → `IsParticipant()` (caller or callee). Not
`RequireCallMember`, so a still-ringing callee can ask. A non-participant
gets `call:notfound` (cannot walk arbitrary room ids).

**Emits** `call:status:ack`

```json
{
  "callType": "VOICE",
  "chatType": "DIRECT",
  "status": "inprogress",
  "callerId": "...",
  "calleeId": "..."
}
```

Withheld: `callerDeviceId`, `envelopes`.

A `rejected` / `ended` room is still readable until TTL expiry.

---

### 8.15 `call:reconnected` — media path recovered

Package `callreconnected`. Same name inbound and outbound.

**Inbound** `{ "callRoomId": "..." }`

**Guards** `RequireCall` → `AllowsAccept()` (`pending` | `inprogress`). Uses
`RequireCall` (not member) so a party dropped from `call:members` can still
announce.

**Flow** Concurrent:

- `media.LeaveRoom(roomId, deviceId)` — drop stale mediasoup peer
- `ListCallMembers(exclude sender device)`

`LeaveRoom` `success: false` is logged and **ignored** (same as leave). The
reconnecting device is **not** removed from `call:members`.

**Emits** `call:reconnected` `{ "callRoomId": "..." }` to every other member.
The client then re-runs join / create-webrtc / produce.

---

### 8.16 `call:leaved` — leave / end

Package `callleaved` (spelled "leaved" on the wire).

**Inbound** `{ "callRoomId": "..." }`

**Guards** `RequireCallMember`.

**Flow** Concurrent: `LeaveRoom(roomId, deviceId)`,
`RemoveCallMember(deviceId)`, `UpdateCallStatus(ended)`. Then fan out
`call:ended`. Then, if the snapshot status was still `pending` **and** the
leaver is the original caller, fire the async ended push (§10).

`LeaveRoom` `success: false` is logged and ignored.

**Who receives `call:ended`**

| Condition | Targets |
| --- | --- |
| Status was `pending` **and** leaver is the caller | Each `envelopes[].receiverDeviceID` as the callee (ringing devices are not in `call:members`) |
| Otherwise | `ListCallMembers` with exclude `""` — remaining hash members |

The leaver's device was already `HDEL`'d, so it does **not** receive
`call:ended`. The leaving client must tear down its UI itself (optimistic),
not wait for this event.

**Emits** `call:ended`

```json
{ "callRoomId": "...", "userId": "<leaver userId>" }
```

`events.go` still says DIRECT leave ends the call for both and GROUP leave
only removes the leaver. The handler does **not** branch on `chatType`;
behaviour is the same. The practical difference is only how many members
remain.

---

## 9. Error semantics

Built only by `socketerror.Service`. Methods take **no data argument** —
category only, no per-call leakage.

| Event | When |
| --- | --- |
| `BAD_REQUEST` | Decode failure, validation failure, self-call |
| `INTERNAL_SERVER_ERROR` | Panic, unexpected non-nil return, Redis/gRPC transport, media response anomaly (`success: false`, empty ids, populated `error` field) |
| `ACCESS_DENIED` | Auth middleware: session missing, mismatched, or revoked |

```json
{
  "event": "BAD_REQUEST",
  "status": "error",
  "data": { "code": "BAD_REQUEST", "message": "<generic constant>" }
}
```

`call:notfound` is **not** an error envelope. It is `status: "success"` (§6).

---

## 10. Push notifications (offline callee)

Two async processors. `Process` never blocks and never fails the socket
handler. Work runs on `AsyncRunner` with an app-lifetime context (not the
request context). Presence lookup: `adminOnlineDevice.GetPrimaryDevice`.
Lookup failure **fails as online** (skip push). Publish failures are logged
and swallowed.

| Processor | Fired by | Condition |
| --- | --- | --- |
| `callincomingnotification` | `call:start`, after `call:incoming` fan-out | Callee's primary (mobile) device is offline |
| `callendednotification` | `call:leaved`, after `call:ended` fan-out | Snapshot status `pending` **and** leaver is the caller **and** callee primary device offline |

**Kafka / notification payloads**

```json
{
  "senderUserId": "...",
  "callerDeviceID": "...",
  "callerDisplayName": "...",
  "callRoomId": "...",
  "callType": "VOICE",
  "chatType": "DIRECT",
  "notificationType": "call:incoming"
}
```

`callerDisplayName` is the authenticated caller's `session.DisplayName`.
`callerDeviceID` casing is inconsistent with the rest of the wire
(`callerDeviceId` on sockets); it is the current notification contract.

```json
{
  "callerUserId": "...",
  "callRoomId": "...",
  "notificationType": "call:ended"
}
```

---

## 11. Wire cheat sheet

### Inbound payloads

| Event | JSON |
| --- | --- |
| `call:start` | `{ calleeId, callType, chatType, envelopes: [{ receiverDeviceID, ciphertext }] }` |
| `call:ringing:accepted` | `{ callRoomId }` |
| `call:rejected` | `{ callRoomId }` |
| `call:accept` | `{ callRoomId }` |
| `call:join` | `{ callRoomId }` |
| `call:join:with-webrtc` | `{ callRoomId }` |
| `call:create:webrtc` | `{ callRoomId, direction }` |
| `call:connect:webrtc` | `{ transportId, callRoomId, dtlsParameters }` |
| `call:produce` | `{ transportId, callRoomId, kind, rtpParameters }` |
| `call:consume` | `{ producerId, callRoomId, rtpCapabilities }` |
| `call:set:preferred:layers` | `{ callRoomId, consumerId, spatialLayer, temporalLayer? }` |
| `call:get:producers` | `{ callRoomId }` |
| `call:mute` | `{ producerId, callRoomId }` |
| `call:unmute` | `{ producerId, callRoomId }` |
| `call:status` | `{ callRoomId }` |
| `call:reconnected` | `{ callRoomId }` |
| `call:leaved` | `{ callRoomId }` |

### Outbound `data` (inside `{ event, status: "success", data }`)

| Event | JSON |
| --- | --- |
| `call:ringing` | `{ callRoomId }` |
| `call:incoming` | `{ callRoomId, callerId, callerDeviceId, callerDisplayName, callType, ciphertext }` |
| `call:ringing:accepted` | `{ callRoomId }` |
| `call:rejected` (decline) | `{ callRoomId }` |
| `call:rejected` (blocked) | omitted / `{}` |
| `call:accepted` (caller) | `{ callRoomId, config: { urls, credential } }` |
| `call:accepted` (callee) | same + `ciphertext`, `callerDeviceId` |
| `call:join:ack` | `{ callRoomId, routerRtpCapabilities }` |
| `call:join:with-webrtc:ack` | `{ callRoomId, routerRtpCapabilities, sendTransport, recvTransport, existingProducers }` |
| `call:create:webrtc:ack` | `{ id, direction, iceParameters, iceCandidates, dtlsParameters }` |
| `call:connect:webrtc:ack` | `{ connected }` |
| `call:produce:ack` | `{ producerId }` |
| `call:new:producer` | `{ producerId, kind }` |
| `call:consume:ack` | `{ id, producerId, kind, rtpParameters }` |
| `call:set:preferred:layers:ack` | `{ success, spatialLayer, temporalLayer }` |
| `call:get:producers:ack` | `{ producers: [{ producerId, peerId, kind }] }` |
| `call:status:ack` | `{ callType, chatType, status, callerId, calleeId }` |
| `call:muted` | `{ callRoomId }` |
| `call:unmuted` | `{ callRoomId }` |
| `call:reconnected` | `{ callRoomId }` |
| `call:ended` | `{ callRoomId, userId }` |
| `call:notfound` | `{ callRoomId }` |

---

## 12. Related: Media Service NATS (not a socket event)

The media service publishes lifecycle messages on NATS subject
`media.events.>` (`NATS_MEDIA_EVENT_SUBJECT`). The gateway's
`mediaevent` handler **only logs** them (OpenTelemetry slog). They are
**not** forwarded as Socket.IO call events. Do not confuse
`media.events.peer.joined` with `call:join`.

---

## 13. Known gaps (code vs intent)

- **`call:rejected` and `call:accept` skip `IsCallee`.** `call:accept` is
  the more serious gap (TURN). Copy the check from `call:ringing:accepted`.
- **`call:join` skips `IsParticipant`** and does not join a Socket.IO room
  (dead `rooms` / `emit` dependencies).
- **No Redis delete** on terminal status — TTL only.
- **`call:leaved` does not send `call:ended` to the leaver**, despite older
  comments saying it does. The leaver must tear down locally.
- **`chatType` GROUP** is validated on start but leave/end does not treat
  GROUP differently from DIRECT.
- **`call:get:producers` is polling**; a producer-added/closed push would
  replace it. `call:join:with-webrtc:ack.existingProducers` covers the
  reconnect poll for new clients.
- **`call:join:with-webrtc` retries create extra transports**
  (`CreateWebRtcTransport` is not idempotent). Same as the old
  `call:create:webrtc` path. True request-id dedup is Phase 2.

These do not change the wire catalog above; they are implementation caveats
when extending the surface.
