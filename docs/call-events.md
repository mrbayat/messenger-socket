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
4. NATS quality fan-out: `internal/application/messaging/mediaevent` +
   `internal/application/service/callpeerconnectionquality`

Client-facing extracts (same wire, shorter):
`docs/frontend-call-join-with-webrtc-mute-toggle.md`,
`docs/frontend-call-restart-ice.md`,
`docs/frontend-call-peer-connection-quality.md`.

**Contents.** §1 travel · §2 enums · §3 catalog · §4 sequence · §5
diagrams · §6 state · §7 handlers · §7.1 rate limits · §8 event
reference (including §8.15 quality) · §9 errors · §10 push · §11 cheat
sheet · §12 NATS · §13 gaps · §14 name index.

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

**UUIDv7 is only required for identity/room ids the gateway generates
or already issued:**

| Field | Rule |
| --- | --- |
| `callRoomId` (every inbound that has it) | required UUIDv7 |
| `call:start` `calleeId` | required UUIDv7 |
| `call:start` `envelopes[].receiverDeviceID` | required UUIDv7, max 200 chars |

**Not UUIDv7** (mediasoup / opaque ids — required non-empty string
only): `transportId`, `producerId`, `consumerId`, and all ICE/DTLS/RTP
blobs. Empty / whitespace → `BAD_REQUEST`.

Validation lives on the payload types (`internal/domain/call/validate.go`);
its error text is observability-only and never reaches the client.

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

Call lifecycle outcomes (`call:notfound`, `call:busy`, `call:not:allowed`, `call:already:accepted`,
`call:accepted:by:another:device`, `call:already:accepted:by:this:device`)
use `status: "success"`. Switch on `envelope.event`, not only `status`.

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

**Exception (not on `message`):** inbound rate-limit rejection emits the
Socket.IO event name `rate_limit_exceeded` (see §7.1). It is not a
`ResponsePayload` envelope.

---

## 2. Enums (closed sets)

| Field | Wire values | Notes |
| --- | --- | --- |
| `callType` | `VOICE`, `VIDEO` | Uppercase |
| `chatType` | `DIRECT`, `GROUP` | Uppercase. `GROUP` is valid on `call:start`. Direct single-device accept (§8.4) applies **only** to `DIRECT`. Leave/end do **not** branch on `chatType`. |
| `status` (room) | `pending`, `inprogress`, `rejected`, `ended` | `rejected` / `ended` are terminal |
| `status` (peer connection quality) | `poor`, `good` | Only on outbound `call:peer:connection:quality` `data.status`. Distinct from envelope `status` and from room `status`. |
| `direction` | `send`, `recv` | **Lowercase**. Used on the media RPC, **not** on the client join payload (join always creates both). |
| `kind` | `audio`, `video` | **Lowercase** |

Opaque strings the gateway **forwards and never parses or logs**:
`ciphertext`, `routerRtpCapabilities`, `iceParameters`, `iceCandidates`,
`dtlsParameters`, `rtpParameters`, `rtpCapabilities`.

Identity on the wire (never from the client payload except `calleeId` /
`receiverDeviceID` on start):

| Who | Source |
| --- | --- |
| Caller / sender `userId`, `deviceId`, `displayName` | Authenticated `UserSessionData` |
| Media peer key | Session `deviceId` (mediasoup `device_id`) — a second device of the same user is a distinct peer |
| Callee user | `call:start` `calleeId` |
| Callee devices | `call:start` `envelopes[].receiverDeviceID` |

---

## 3. Event catalog

**15 inbound** events (each has a registered handler) and **25 outbound**
event names. Three names are dual-direction: `call:rejected`,
`call:ringing:accepted`, `call:reconnected`.

These inbound names are **gone** (no handler): `call:join`,
`call:create:webrtc`, `call:mute`, `call:unmute`. Use
`call:join:with-webrtc` and `call:mute:toggle`. Outbound `call:muted` /
`call:unmuted` still exist (fan-out after a successful toggle).

### 3.1 Inbound → what the server emits on success

| Client sends | Payload | Success outbound | Target |
| --- | --- | --- | --- |
| `call:start` | `StartCallPayload` | `call:ringing` | Caller's socket |
| | | `call:incoming` | Each callee device in `envelopes` |
| `call:ringing:accepted` | `{ callRoomId }` | `call:ringing:accepted` | Caller's initiating device |
| `call:rejected` | `{ callRoomId }` | `call:rejected` `{ callRoomId }` | Caller's initiating device |
| `call:accept` | `{ callRoomId }` | `call:accepted` | Caller's initiating device **and** accepting socket (asymmetric data) |
| | | `call:accepted:by:another:device` | **DIRECT only**, after success: other ringing callee devices from `envelopes` |
| `call:join:with-webrtc` | `{ callRoomId }` | `call:join:with-webrtc:ack` | Joining socket |
| `call:connect:webrtc` | `{ callRoomId, transports: [{ transportId, dtlsParameters }, { … }] }` (exactly 2) | `call:connect:webrtc:ack` `{ transports: [{ transportId, connected }] }` | Requesting socket |
| `call:restart:ice` | `{ callRoomId, transportId }` | `call:restart:ice:ack` | Requesting socket |
| `call:produce` | `{ transportId, callRoomId, kind, rtpParameters }` | `call:produce:ack` | Producing socket |
| | | `call:new:producer` | Every **other** call member device |
| `call:consume` | `{ producerId, callRoomId, rtpCapabilities }` | `call:consume:ack` | Requesting socket |
| `call:set:preferred:layers` | `{ callRoomId, consumerId, spatialLayer, temporalLayer? }` | `call:set:preferred:layers:ack` | Requesting socket |
| `call:get:producers` | `{ callRoomId }` | `call:get:producers:ack` | Requesting socket |
| `call:mute:toggle` | `{ producerId, callRoomId, muted, kind? }` | `call:mute:toggle:ack` `{ callRoomId, muted }` | Requesting socket |
| | | `call:muted` / `call:unmuted` `{ callRoomId, deviceId, kind }` | Every **other** call member |
| `call:status` | `{ callRoomId }` | `call:status:ack` | Requesting socket |
| `call:reconnected` | `{ callRoomId }` | `call:reconnected` `{ callRoomId }` | Every **other** call member |
| `call:leaved` | `{ callRoomId }` | `call:ended` `{ callRoomId, userId }` | Remaining members, or ringing callee devices if the caller cancelled while pending |

### 3.2 Outbound-only / non-success-path outcomes

All of these still use `status: "success"` except the categorical errors in
§9 (`BAD_REQUEST`, `INTERNAL_SERVER_ERROR`, `ACCESS_DENIED`).

| Event | Data | When |
| --- | --- | --- |
| `call:notfound` | `{ callRoomId }` | Access failure (missing room, wrong party, bad status, not a member). Also `call:mute:toggle` when media returns `NOT_FOUND` (no producer of that `kind`). |
| `call:busy` | `{ calleeId }` | `call:start` when the callee has blocked the caller (no room created). The caller sees an occupied line, not a decline. |
| `call:not:allowed` | `{ calleeId }` | `call:start` refused by the callee's calls-privacy setting (`callsVisibility` is `nobody`, or `contacts` and the caller is not in the callee's contacts). No room created. Show "this user doesn't accept calls from you". |
| `call:already:accepted` | `{ callRoomId }` | **DIRECT** `call:accept` after another of the callee's devices already accepted. Close incoming UI; do not enter the call. |
| `call:accepted:by:another:device` | `{ callRoomId }` | **DIRECT**, pushed to still-ringing callee devices after a successful accept. Close incoming/ringing UI; do **not** Reject/Cancel. |
| `call:already:accepted:by:this:device` | `{ callRoomId }` | **DIRECT** same-device `call:accept` retry. No state change. |
| `call:peer:connection:quality` | `{ callRoomId, deviceId, status }` (`poor` \| `good`) | Push-only (§8.15). Media NATS `producer.quality.degraded` / `producer.quality.recovered` (video uplink). Fan-out to other call members; the degraded device is excluded. No inbound equivalent. |

### 3.3 Inbound field rules (all 15)

| Event | UUIDv7 | Other required | Enums / extras |
| --- | --- | --- | --- |
| `call:start` | `calleeId`, each `receiverDeviceID` | `callType`, `chatType`, `envelopes` 1–3, `ciphertext` | `VOICE`/`VIDEO`, `DIRECT`/`GROUP`; device id max 200; ciphertext std base64 ≤65536 |
| `call:ringing:accepted` | `callRoomId` | — | — |
| `call:rejected` | `callRoomId` | — | — |
| `call:accept` | `callRoomId` | — | — |
| `call:join:with-webrtc` | `callRoomId` | — | no `direction` |
| `call:connect:webrtc` | `callRoomId` | `transports` length 2; each `transportId`, `dtlsParameters` | distinct transport ids; ids **not** UUIDv7 |
| `call:restart:ice` | `callRoomId` | `transportId` non-empty | id **not** UUIDv7 |
| `call:produce` | `callRoomId` | `transportId`, `kind`, `rtpParameters` | `kind` `audio`/`video` |
| `call:consume` | `callRoomId` | `producerId`, `rtpCapabilities` | no `kind` |
| `call:set:preferred:layers` | `callRoomId` | `consumerId`, `spatialLayer` (`*int32`, **0 valid**) | `temporalLayer` optional (`*int32`, **0 valid**) |
| `call:get:producers` | `callRoomId` | — | — |
| `call:mute:toggle` | `callRoomId` | `producerId`, `muted` (`*bool`, required) | `true`/`false`; `kind` optional `audio`/`video` (empty → `audio`) |
| `call:status` | `callRoomId` | — | — |
| `call:reconnected` | `callRoomId` | — | — |
| `call:leaved` | `callRoomId` | — | — |

---

## 4. Typical client sequence (happy path)

Both parties are authenticated. After ringing, **caller and callee run the
same media steps**.

```
1.  Caller  → call:start
              ← call:ringing          { callRoomId }
    Callee  ← call:incoming           { deviceEventSeq, callRoomId, callerId, callerDeviceId,
                                        callerDisplayName, callType, ciphertext, timestamp }

2.  Callee  → call:ringing:accepted   { callRoomId }     (optional, UI picked up the ring)
    Caller  ← call:ringing:accepted   { callRoomId }

3.  Callee  → call:accept             { callRoomId }
    Caller  ← call:accepted           { callRoomId, config }
    Callee  ← call:accepted           { callRoomId, config, ciphertext, callerDeviceId }
    (DIRECT, other ringing devices of the same callee)
    Other   ← call:accepted:by:another:device  { callRoomId }

4.  Each party → call:join:with-webrtc { callRoomId }
              ← call:join:with-webrtc:ack
                { callRoomId, routerRtpCapabilities,
                  sendTransport, recvTransport, existingProducers }
                 (feed routerRtpCapabilities to mediasoup device.load();
                  use sendTransport / recvTransport on connect + produce)

5.  Each party → call:connect:webrtc  { callRoomId, transports: [send, recv] }
               ← call:connect:webrtc:ack { transports: [{ transportId, connected }] }

6.  Publisher → call:produce          { transportId, callRoomId, kind, rtpParameters }
              ← call:produce:ack      { producerId }
    Others    ← call:new:producer     { producerId, kind }

7.  Listener  → call:consume          { producerId, callRoomId, rtpCapabilities }
              ← call:consume:ack      { id, producerId, kind, rtpParameters }

7b. Listener  → call:set:preferred:layers  { callRoomId, consumerId, spatialLayer, temporalLayer? }
              ← call:set:preferred:layers:ack  { success, spatialLayer, temporalLayer }
                (optional; caps adaptive ceiling on media-service — no layers-changed push)

8.  Anyone    → call:mute:toggle      { producerId, callRoomId, muted, kind? }
              ← call:mute:toggle:ack  { callRoomId, muted }
    Others    ← call:muted / call:unmuted { callRoomId, deviceId, kind }

9.  Anyone    → call:leaved           { callRoomId }
    Others    ← call:ended            { callRoomId, userId }
```

**Recovery / extras**

| Situation | Event |
| --- | --- |
| Client was backgrounded and must know if the call still exists | `call:status` → `call:status:ack` |
| Media path dropped mid-call; client will re-join / re-produce | `call:reconnected` → others get `call:reconnected`; then `call:join:with-webrtc` |
| Short ICE blip; RTCPeerConnection still alive | `call:restart:ice` → `call:restart:ice:ack`. `success: false` → fall back to the full reconnect path above |
| Another member's video uplink dropped / recovered | `call:peer:connection:quality` `{ callRoomId, deviceId, status: "poor"\|"good" }` (push-only; no inbound) |
| Mid-call joiner missed `call:new:producer` | `call:get:producers` → `call:get:producers:ack` (also on `call:join:with-webrtc:ack.existingProducers`) |
| Callee has blocked the caller | `call:busy` `{ calleeId }` — occupied-line cover; no room created |
| Callee's calls-privacy setting refuses the caller | `call:not:allowed` `{ calleeId }` — no room created |
| Callee declines while still ringing | `call:rejected` → caller gets `call:rejected` `{ callRoomId }` |
| Caller hangs up while still ringing | `call:leaved` → callee devices get `call:ended` (from envelopes) |
| DIRECT: another of your devices accepted while you are still ringing | `call:accepted:by:another:device` — close incoming UI; do not Reject/Cancel |
| DIRECT: you sent `call:accept` after another device already did | `call:already:accepted` — close incoming UI; do not enter the call |
| DIRECT: you sent `call:accept` again on the same device | `call:already:accepted:by:this:device` — ignore; already in the call |

---

## 5. Lifecycle diagrams

### 5.1 Happy path

```mermaid
sequenceDiagram
    participant C as Caller
    participant G as Gateway
    participant R as Redis
    participant M as Media
    participant E as Callee (accepting device)
    participant O as Callee (other device)

    C->>G: call:start
    G->>R: SET call:room (pending)
    G->>R: HSET call:members callerDevice
    G-->>C: call:ringing { callRoomId }
    G-->>E: call:incoming { …, callerDisplayName, ciphertext }
    G-->>O: call:incoming { …, ciphertext }

    E->>G: call:ringing:accepted
    G-->>C: call:ringing:accepted { callRoomId }

    E->>G: call:accept
    G->>R: ClaimDirectAccept (Lua: check + HSET call:members calleeDevice)
    G->>M: CoturnConfig(deviceId)
    G->>R: status = inprogress
    G-->>C: call:accepted { callRoomId, config }
    G-->>E: call:accepted { callRoomId, config, ciphertext, callerDeviceId }
    G-->>O: call:accepted:by:another:device { callRoomId }

    Note over C,E: Both sides now run join-with-webrtc → connect → produce/consume

    C->>G: call:join:with-webrtc { callRoomId }
    G->>M: CreateRoom + CreateWebRtcTransport send+recv
    G-->>C: call:join:with-webrtc:ack { sendTransport, recvTransport, existingProducers }

    C->>G: call:connect:webrtc { callRoomId, transports: [send, recv] }
    G->>M: ConnectWebRtcTransport × 2
    G-->>C: call:connect:webrtc:ack { transports: [{ transportId, connected }] }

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

`call:accepted:by:another:device` is **DIRECT only** and is omitted when the
callee has a single envelope device. GROUP skips the ClaimDirectAccept gate
and the sibling notify.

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

### 5.3 Recovery / extras (ICE vs reconnect vs quality)

```mermaid
flowchart TD
  A[Local media trouble] --> B{PC / transport still alive?}
  B -->|yes, ICE disconnected| C[call:restart:ice per transport]
  C --> D{ack success?}
  D -->|true| E[JSON.parse iceParameters + transport.restartIce]
  D -->|false| F[call:reconnected]
  B -->|no, PC closed / dead| F
  F --> G[call:join:with-webrtc new transports]
  G --> H[call:connect:webrtc then produce / consume]

  I[Media NATS video uplink] --> J[call:peer:connection:quality]
  J --> K[UI badge on data.deviceId — do not restart ICE]
```

---

## 6. State model

### Redis

Owned only by `callstate.Service`. Handlers never talk to Redis directly.

| Key | Type | TTL | Value |
| --- | --- | --- | --- |
| `call:room:{callRoomId}` | String | 24h (`redis.ttl.call_room`, fallback `DefaultCallTTL`) | JSON `CallSignalingData` |
| `call:members:{callRoomId}` | Hash | 24h sliding (`redis.ttl.call_members`, fallback `CallMembersTTL`) | field `deviceId` → value `userId` |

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
| `call:join:with-webrtc` | Unchanged (media only) |
| After `call:leaved` | Leaver's device removed |

Ringing callee devices are **not** members. That is why:

- `call:accept` / `call:ringing:accepted` / `call:rejected` / `call:status`
  cannot use the member guard
- `call:leaved` while still `pending` (caller cancel) fans out using
  **envelopes**, not the members hash
- a still-ringing callee **cannot** send `call:leaved` (not a member); they
  decline with `call:rejected`

DIRECT accept uses the atomic `ClaimDirectAccept` to decide whether a
receiver device has already accepted and, if not, record this one (§8.4).

### Access guards

Every handler after `call:start` uses one of these. Failures all become
`call:notfound` `{ callRoomId }` (same shape, no reason).

| Guard | Assertion | Used by |
| --- | --- | --- |
| `RequireCall` | Room exists | `call:ringing:accepted`, `call:rejected`, `call:accept`, `call:join:with-webrtc`, `call:status`, `call:reconnected` |
| `RequireCallMember` | Room exists **and** sender `deviceId` is in `call:members` | `call:connect:webrtc`, `call:restart:ice`, `call:produce`, `call:consume`, `call:set:preferred:layers`, `call:get:producers`, `call:mute:toggle`, `call:leaved` |

Status gates on top of `RequireCall`:

| Gate | Passes when | Used by |
| --- | --- | --- |
| `AllowsRingingAccepted()` | `pending` | `call:ringing:accepted` |
| `AllowsReject()` | `pending` | `call:rejected` |
| `AllowsAccept()` | `pending` or `inprogress` | `call:accept`, `call:reconnected` |

`call:status` additionally requires `IsParticipant()` (caller **or** callee).
`call:ringing:accepted` additionally requires `IsCallee()`.
`call:rejected` and `call:accept` do **not** check `IsCallee`.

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
  3. p.Validate()           → BAD_REQUEST, return nil
  4. RequireCall / RequireCallMember (+ optional status / party gate)
                            → call:notfound, return nil
  5. gRPC / Redis
  6. emit
```

Packages: `callstart`, `callringingaccepted`, `callreject`, `callaccept`,
`calljoinwithwebrtc`, `callconnectwebrtc`, `callrestartice`, `callproduce`,
`callconsume`, `callsetpreferredlayers`, `callgetproducers`, `callmutetoggle`,
`callstatus`, `callreconnected`, `callleaved`.

- Validation error text never reaches the wire (categorical `BAD_REQUEST`).
- `handle()` returns `nil` for every handled outcome. Non-nil is only
  unexpected I/O (Redis/gRPC), which becomes `INTERNAL_SERVER_ERROR`.
- Panics are caught by the same wrapper.

### 7.1 Rate limits (inbound only)

Per-event token bucket (`provideRateLimitRegistry`). Defaults from env
(`RATELIMIT_CALL_INIT_*`, `RATELIMIT_ROOM_*`, `RATELIMIT_CALL_SIGNAL_*`).
Cost is tokens consumed per emit.

| Bucket | Default capacity / refill | Cost | Events |
| --- | --- | --- | --- |
| `CALL_INIT` | 5 / 1 per sec | **2** | `call:start` |
| `ROOM` | 10 / 2 per sec | 1 | `call:rejected`, `call:accept`, `call:join:with-webrtc`, `call:connect:webrtc`, `call:leaved` |
| `CALL_SIGNAL` | 30 / 10 per sec | 1 | `call:restart:ice`, `call:produce`, `call:consume`, `call:set:preferred:layers`, `call:get:producers`, `call:mute:toggle`, `call:status`, `call:reconnected` |
| default (unlisted) | capacity **0** = unlimited | — | **`call:ringing:accepted` is not in the registry** (§13) |

On reject the handler is **not** run. The socket stays connected. The
client sees a **raw Socket.IO emit** (not `message`):

```json
{
  "event": "<inbound name, e.g. call:start>",
  "limited_by": "user|ip",
  "retry_after": 1
}
```

Event name: `rate_limit_exceeded`. If the client used emit-with-ack, the
ack is `{ "error": "rate_limited", "retry_after": <seconds> }`.

Outbound events (acks, fan-out, quality) are not rate-limited.

---

## 8. Event reference

### 8.1 `call:start` — initiate a call

Package `callstart`. Only event with a block check, an ID generator, and no
pre-existing room.

**Inbound**

```json
{
  "calleeId": "user-uuidv7",
  "callType": "VOICE",
  "chatType": "DIRECT",
  "envelopes": [
    { "receiverDeviceID": "device-uuidv7", "ciphertext": "base64..." }
  ]
}
```

Validation:

| Field | Rule |
| --- | --- |
| `calleeId` | required, UUIDv7 |
| `callType` | `VOICE` \| `VIDEO` |
| `chatType` | `DIRECT` \| `GROUP` |
| `envelopes` | 1–3 items |
| `receiverDeviceID` | required, UUIDv7, max **200** chars (`MaxCallStartReceiverDeviceIDLen`) |
| `ciphertext` | required, valid standard base64, max **65536** bytes (`domainciphertext.Validate`). `MaxCallStartCiphertextLen` (600) in `signaling.go` is unused |

Self-call (`calleeId == session.UserID`) is checked in the handler after
validation → `BAD_REQUEST`.

**Flow**

1. Decode, session, validate.
2. Self-call → `BAD_REQUEST`.
3. Call permission (`CallPermissionService.CanCall`), first match wins:
   - callee blocked caller → `call:busy`
   - callee `callsVisibility` = `everyone` (or unset) → allowed
   - `nobody` → `call:not:allowed`
   - `contacts` → allowed only if the caller is in the **callee's own**
     contacts (one direction — the caller having saved the callee does not
     count); otherwise `call:not:allowed`
   - any other value → `call:not:allowed`

   Transport error → `INTERNAL_SERVER_ERROR` (fail closed).
4. Generate `callRoomId` (UUIDv7).
5. Concurrent: `CreateCall` + `AddCallMember(caller device)`. Only after
   both succeed, persist one
   row per distinct envelope `receiverDeviceID` in the DeviceEventStore (one
   `AppendBatch`, `event_type` = `call:incoming:offline`, `user_id` = callee,
   idempotency key `{callRoomId}:{deviceId}:call:incoming:offline`). The
   stored name marks the row as the offline-delivery copy; the wire event is
   `call:incoming` realtime and `call:incoming:offline` on replay
   (`DEVICE_EVENT_BATCH`). Any error aborts with no emits. The ordering
   means a failed Redis write never leaves a durable row that would replay
   `call:incoming:offline` for a call that does not exist; a failed
   `AppendBatch` after Redis succeeded only leaves an unreferenced
   `call:room` that expires with its TTL.
6. `call:ringing` to caller.
7. `call:incoming` per persisted row, with its store-assigned `deviceEventSeq`
   (best-effort; an offline device gets it on replay after reconnect).
8. Async push if callee's primary (mobile) device is offline (§10).

**Outbound to caller** — `call:ringing`

```json
{ "callRoomId": "..." }
```

**Outbound to each callee device** — `call:incoming`

```json
{
  "deviceEventSeq": 42,
  "callRoomId": "...",
  "callerId": "...",
  "callerDeviceId": "...",
  "callerDisplayName": "...",
  "callType": "VOICE",
  "ciphertext": "base64...",
  "timestamp": 1791387052192
}
```

`callerDisplayName` is `session.DisplayName`. `timestamp` is the server time
of `call:start` (Unix ms). Absent on purpose: `chatType`. Replay delivers the
same shape, possibly long after the call ended — the client can treat an old
`timestamp` as a missed call and checks `call:status` for `callRoomId` before
ringing a recent one.

**Failures**

| Condition | Response |
| --- | --- |
| Decode / validation / self-call | `BAD_REQUEST` |
| Callee has blocked the caller | `call:busy` `{ calleeId }` — no reason |
| Callee's calls-privacy setting refuses the caller | `call:not:allowed` `{ calleeId }` |
| Permission-lookup transport error | `INTERNAL_SERVER_ERROR` |
| Redis write failure | `INTERNAL_SERVER_ERROR` |
| DeviceEventStore `AppendBatch` failure (`call:incoming` persist) | `INTERNAL_SERVER_ERROR` — no `call:ringing`, no `call:incoming` |

---

### 8.2 `call:ringing:accepted` — ring UI picked up (pre-media)

Package `callringingaccepted`. Distinct from `call:accept`: UI accepted the
ring; no TURN, no membership write.

**Inbound** `{ "callRoomId": "..." }` (UUIDv7)

**Guards** `RequireCall` → `AllowsRingingAccepted()` (`pending`) →
`IsCallee(sender)`. All three → `call:notfound`.

**Emits** `call:ringing:accepted` `{ callRoomId }` to the caller's initiating
device (`RouteToDevice(callerId, callerDeviceId)`). Not to the callee.

---

### 8.3 `call:rejected` — callee declines

Package `callreject`.

**Inbound** `{ "callRoomId": "..." }` (UUIDv7)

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

A ringing callee must use this event to decline. `call:leaved` requires
membership, which ringing callees do not have.

---

### 8.4 `call:accept` — accept + TURN credentials

Package `callaccept`. This is where TURN leaves the gateway.

**Inbound** `{ "callRoomId": "..." }` (UUIDv7)

**Guards** `RequireCall` → `AllowsAccept()` (`pending` or `inprogress`).

> The handler does **not** verify `IsCallee`. Same practical limit as §8.3;
> this gap matters more because TURN credentials are handed out.

**Direct single-device accept** (`chatType == DIRECT` only). After the
status gate, `ClaimDirectAccept(callRoomId, CallerDeviceID, deviceId, userId)`
runs one Lua script on `call:members:{callRoomId}`: it ignores the caller's
device, inspects the remaining (receiver) devices and, only when there are
none, writes this device (`HSET` + members TTL) in the same atomic step.
Two devices accepting at the same instant therefore cannot both win.

| Receiver members | Outcome | Client |
| --- | --- | --- |
| none | This device is recorded — continue Coturn / status / emit | Enter the call on `call:accepted` |
| this session's `deviceId` | `call:already:accepted:by:this:device` `{ callRoomId }`. No Coturn, no status write, no member write, no sibling notify | Already in the call; ignore |
| any other `deviceId` | `call:already:accepted` `{ callRoomId }` to **this** socket. Same no-mutation rule | Close incoming UI; do not enter the call |

**GROUP** skips this gate so multiple receivers may accept/join.

After a **successful** DIRECT accept, remaining `envelopes[].receiverDeviceID`
values (except the accepting device) receive `call:accepted:by:another:device`
`{ callRoomId }` via `RouteToDevice`. Those devices close incoming/ringing UI
and must **not** Reject/Cancel — the call is live on another device. A
per-target routing failure is logged and does not fail the accept. A single
callee device (one envelope) produces no extra event.

All four accept-related outbound events use `status: "success"`.

**Flow** Concurrent under `errgroup` (only if the Direct gate did not block):

- `media.CoturnConfig(deviceId)` — accepting **device's** TURN pair
- `UpdateCallStatus(callRoomId, inprogress)`

Then: build config → `AddCallMember(session.DeviceID, userId)` (GROUP only;
DIRECT was recorded by the claim) → dual emit → DIRECT sibling notify from
envelopes.

If the errgroup fails on DIRECT, the claim is released with
`RemoveCallMember` (best-effort, logged on failure) so a Coturn failure never
leaves a member behind and the retry still looks like a first accept. A
sibling device that hit the claim during that window has already received
`call:already:accepted`. On GROUP the member write stays **after** the group.
A Coturn failure *can* leave status `inprogress`; that is intentional so a
retry still passes `AllowsAccept()`.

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
other devices, and never on `call:accepted:by:another:device`.

---

### 8.5 `call:join:with-webrtc` — join + both transports

Package `calljoinwithwebrtc`. First contact with mediasoup: CreateRoom
plus send and recv transports in one round-trip. Replaces the removed
`call:join` and `call:create:webrtc`.

**Inbound** `{ "callRoomId": "..." }` (UUIDv7) — no `direction`; both send
and recv are always created.

**Guards** `RequireCall` only (not `RequireCallMember`, not `IsParticipant`).
Does **not** write `call:members`.

**Flow**

1. `media.CreateRoom(roomId, deviceId)` — must finish first (Router).
   CreateRoom is idempotent on room id.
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
retry creates extra transports. Media `MAX_TRANSPORTS_PER_PEER` + periodic
cleanup bound growth.

**Reconnect.** Client still sends `call:reconnected` first (LeaveRoom stale
peer). Then `call:join:with-webrtc` returns a fresh peer, both transports,
and other peers' producers so the client can skip `call:get:producers`.
`call:connect:webrtc` / `call:produce` / `call:consume` stay separate.
`call:get:producers` remains available as a poll fallback.

---

### 8.6 `call:connect:webrtc` — DTLS handshake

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

Exactly two transports (`RequiredConnectWebRtcTransportCount = 2`, send +
recv). Each `transportId` and `dtlsParameters` required; `dtlsParameters` is
only checked non-empty; `transportId` is a mediasoup id (**not** UUIDv7).
Transport ids must be distinct. Duplicate `transportId` → `BAD_REQUEST`.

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

### 8.6.1 `call:restart:ice` — short-path ICE refresh

Package `callrestartice`.

Covers a **brief network blip** while the client's `RTCPeerConnection` is
still alive. Does **not** replace `call:reconnected`. That event remains
for a long drop / dead PC (it still calls `LeaveRoom` and the client
re-runs `call:join:with-webrtc`). This event never calls `LeaveRoom`,
never writes Redis, and never builds a new transport.

**Inbound**

```json
{ "callRoomId": "...", "transportId": "..." }
```

`callRoomId` required UUIDv7. `transportId` required non-empty string
(mediasoup id — **not** UUIDv7), same rule as `call:connect:webrtc`.

**Guards** `RequireCallMember`. A ringing device has no transport, so
membership is the logical gate.

**Flow** single RPC `media.RestartIce(roomId, deviceId, transportId)`.
No `errgroup`. No Redis mutation.

**Error mapping** (same principle as `call:connect:webrtc:ack`: the client
decides; gone-transport is a signal, not an envelope error)

| RPC result | Handler |
| --- | --- |
| gRPC transport failure (media unreachable) | `INTERNAL_SERVER_ERROR` — transient; retry is reasonable |
| media `NOT_FOUND` / `FAILED_PRECONDITION` / `INVALID_ARGUMENT` | **not** an error envelope → ack `{ success: false }` |

**Emits** `call:restart:ice:ack` — requesting socket only (`EmitLocal`).
No fan-out (same as `call:consume:ack` / `call:set:preferred:layers:ack`).

Success:

```json
{ "success": true, "callRoomId": "...", "transportId": "...", "iceParameters": "{...}" }
```

Gone (client should run `call:reconnected` → `call:join:with-webrtc`):

```json
{ "success": false, "callRoomId": "...", "transportId": "..." }
```

`iceParameters` is present only when `success` is true (`omitempty`). It
is an opaque blob: the gateway forwards it and never parses or logs it.

---

### 8.7 `call:produce` — publish a stream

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

`kind` is `audio` | `video`. `transportId` / `rtpParameters` are
non-empty opaque strings (not UUIDv7). `rtpParameters` is never parsed
or logged. Produce on the **send** transport from the join ack.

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

### 8.8 `call:consume` — subscribe to a producer

Package `callconsume`. No fan-out.

**Inbound** `{ "producerId": "...", "callRoomId": "...", "rtpCapabilities": "{...}" }`

`producerId` and `rtpCapabilities` are required non-empty (not UUIDv7).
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

### 8.9 `call:set:preferred:layers` — preferred consumer layers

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
| `callRoomId` | yes | UUIDv7 |
| `consumerId` | yes | From `call:consume:ack` `id` (not producerId). Mediasoup id, **not** UUIDv7 |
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

### 8.10 `call:get:producers` — poll existing producers

Package `callgetproducers`. For clients that missed live `call:new:producer`.
Prefer `existingProducers` on `call:join:with-webrtc:ack` after join /
reconnect.

**Inbound** `{ "callRoomId": "..." }` (UUIDv7)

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

### 8.11 `call:mute:toggle` — mute or unmute audio or video

Package `callmutetoggle`. Replaces the removed `call:mute` and `call:unmute`.
The same event covers both audio and video; there is no separate video-toggle
event.

**Inbound**

```json
{
  "producerId": "...",
  "callRoomId": "...",
  "muted": true,
  "kind": "audio"
}
```

`muted` is required (`true` | `false`). Missing → `BAD_REQUEST`.
`producerId` is a required non-empty mediasoup id (**not** UUIDv7).
`kind` is optional: `"audio"` or `"video"`. Omitted, empty, or
whitespace-only → treated as `"audio"` (published clients that do not
send `kind` keep working). Any other value (e.g. `"screen"`) →
`BAD_REQUEST`; no media RPC.

**Guards** `RequireCallMember`.

**Flow**

- `muted: true` → `media.MuteProducer(..., kind)`
- `muted: false` → `media.UnmuteProducer(..., kind)`

Media `NOT_FOUND` (no producer of that kind, e.g. video mute on an
audio-only call) → `call:notfound` `{ callRoomId }`, same as a membership
miss on this path. Not `INTERNAL_SERVER_ERROR`.

On `success: false` (including proto3 default false) → `INTERNAL_SERVER_ERROR`,
no ack and no fan-out.

On success: ack the requesting socket, then `ListCallMembers` excluding the
requesting device and fan-out. No Redis write — mute state lives on the SFU.

**Emits**

- `call:mute:toggle:ack` `{ "callRoomId": "...", "muted": true }` to the
  requesting socket.
- `call:muted` or `call:unmuted` `{ "callRoomId": "...", "deviceId": "...",
  "kind": "video" }` to every other member (requesting device excluded).
  `deviceId` is the peer who toggled. Per-target failures are logged;
  the loop continues.

Opposite of `call:leaved` on `success: false`: mute **aborts**, leave
**proceeds**.

`UnmuteProducerRequest` in `media.proto` uses camelCase field names
(`roomId`, `deviceId`, `producerId`, `kind`); Go identifiers and JSON names
match snake_case siblings. `kind` is protobuf field 4 on both Mute and
Unmute; an older media deploy ignores the unknown field and behaves as
audio.

---

### 8.12 `call:status` — read current room state

Package `callstatus`. Pure gateway read: no media RPC, no Redis write.

Use when a client was backgrounded/killed and must decide: restore UI, keep
ringing, or tear down.

**Inbound** `{ "callRoomId": "..." }` (UUIDv7)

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

### 8.13 `call:reconnected` — media path recovered

Package `callreconnected`. Same name inbound and outbound.

**Inbound** `{ "callRoomId": "..." }` (UUIDv7)

**Guards** `RequireCall` → `AllowsAccept()` (`pending` | `inprogress`). Uses
`RequireCall` (not member, **not** `IsParticipant`) so a party dropped from
`call:members` can still announce. Same class of gap as join-with-webrtc:
any authenticated socket that knows the UUIDv7 can trigger `LeaveRoom` +
fan-out (§13).

**Flow** Concurrent:

- `media.LeaveRoom(roomId, deviceId)` — drop stale mediasoup peer
- `ListCallMembers(exclude sender device)`

`LeaveRoom` `success: false` is logged and **ignored** (same as leave). The
reconnecting device is **not** removed from `call:members`.

**Emits** `call:reconnected` `{ "callRoomId": "..." }` to every other member.

The client then re-runs `call:join:with-webrtc` → `call:connect:webrtc` →
`call:produce` / `call:consume`. Do not reuse old transport ids.

This is the **long drop** path. A short ICE blip with a live
`RTCPeerConnection` uses `call:restart:ice` instead (§8.6.1) — that
event does not `LeaveRoom`.

---

### 8.14 `call:leaved` — leave / end

Package `callleaved` (spelled "leaved" on the wire).

**Inbound** `{ "callRoomId": "..." }` (UUIDv7)

**Guards** `RequireCallMember`. A ringing callee is not a member and cannot
leave this way (§8.3).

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

`events.go` comments still say DIRECT leave ends the call for both and GROUP
leave only removes the leaver, and that `call:ended` includes the leaver.
The handler does **not** branch on `chatType` and does **not** emit to the
leaver. The practical difference is only how many members remain.

---

### 8.15 `call:peer:connection:quality` — video uplink hint (outbound-only)

No inbound handler. No client emit. Package
`internal/application/service/callpeerconnectionquality`, triggered from
the NATS `mediaevent` consumer.

**When.** Media publishes `producer.quality.degraded` or
`producer.quality.recovered` (video uplink only). The gateway maps:

| NATS `type` | `data.status` |
| --- | --- |
| `producer.quality.degraded` | `poor` |
| `producer.quality.recovered` | `good` |

Every other NATS media type stays log-only (§12).

**Flow**

1. Decode NATS envelope `{ type, timestamp, roomId, deviceId, payload }`.
   Always log. Empty `type` → warn, no fan-out.
2. If type is one of the two above, `FanOut(roomId, deviceId, quality)`.
3. Empty / whitespace `roomId` or `deviceId` → log, drop, no panic.
4. `ListCallMembers(roomId, excludeDeviceID = deviceId)` — Redis read
   only. Error (expired room, Redis) → log, drop, no emit.
5. Empty remaining members (sole device left) → no emit.
6. `RouteToDevice` each remaining member. Per-target failure is logged;
   the loop continues. Never fails the NATS consume.

No gRPC to media. No Redis write. The degraded device **never** receives
the event about itself.

**Emits** on channel `message` (envelope `status` is always `"success"`):

```json
{
  "event": "call:peer:connection:quality",
  "status": "success",
  "data": {
    "callRoomId": "...",
    "deviceId": "<peer whose video uplink changed>",
    "status": "poor"
  }
}
```

`data.deviceId` is the **source peer**, not the recipient. No `kind`
(always video). No `producerId`. No `userId`.

Two fields named `status`: envelope = delivery class; `data.status` =
`poor` \| `good`. Switch on `envelope.event` **and** `data.status`.

**Client.** UI hint on that peer's video tile. Do **not** send
`call:restart:ice` or `call:reconnected` because of this event. Best-effort:
a joiner who missed `poor` may have no badge until the next change.

---

## 9. Error semantics

Built only by `socketerror.Service`. Methods take **no data argument** —
category only, no per-call leakage.

| Event | When |
| --- | --- |
| `BAD_REQUEST` | Decode failure, validation failure, self-call |
| `INTERNAL_SERVER_ERROR` | Panic, unexpected non-nil return, Redis/gRPC transport, media response anomaly (`success: false`, empty ids, populated `error` field). Exception: `call:restart:ice` media `NOT_FOUND` / `FAILED_PRECONDITION` / `INVALID_ARGUMENT` is ack `{ success: false }`, not this envelope. Exception: `call:mute:toggle` media `NOT_FOUND` (no producer of that kind) is `call:notfound`, not this envelope. |
| `ACCESS_DENIED` | Auth middleware: session missing, mismatched, or revoked |

```json
{
  "event": "BAD_REQUEST",
  "status": "error",
  "data": { "code": "BAD_REQUEST", "message": "<generic constant>" }
}
```

`call:notfound`, the Direct multi-device accept events (§3.2), and
`call:peer:connection:quality` (§8.15) are **not** error envelopes. They
are `status: "success"` (§6). Rate-limit rejection is a separate Socket.IO
event (`rate_limit_exceeded`, §7.1), not this table.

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
| `call:join:with-webrtc` | `{ callRoomId }` |
| `call:connect:webrtc` | `{ callRoomId, transports: [{ transportId, dtlsParameters }, { transportId, dtlsParameters }] }` |
| `call:restart:ice` | `{ callRoomId, transportId }` |
| `call:produce` | `{ transportId, callRoomId, kind, rtpParameters }` |
| `call:consume` | `{ producerId, callRoomId, rtpCapabilities }` |
| `call:set:preferred:layers` | `{ callRoomId, consumerId, spatialLayer, temporalLayer? }` |
| `call:get:producers` | `{ callRoomId }` |
| `call:mute:toggle` | `{ producerId, callRoomId, muted, kind? }` (`kind` `audio`/`video`; omitted → `audio`) |
| `call:status` | `{ callRoomId }` |
| `call:reconnected` | `{ callRoomId }` |
| `call:leaved` | `{ callRoomId }` |

### Outbound `data` (inside `{ event, status: "success", data }`)

| Event | JSON |
| --- | --- |
| `call:ringing` | `{ callRoomId }` |
| `call:incoming` | `{ deviceEventSeq, callRoomId, callerId, callerDeviceId, callerDisplayName, callType, ciphertext, timestamp }` (persisted; replayed) |
| `call:ringing:accepted` | `{ callRoomId }` |
| `call:rejected` (decline) | `{ callRoomId }` |
| `call:busy` (blocked / occupied) | `{ calleeId }` |
| `call:not:allowed` (calls privacy) | `{ calleeId }` |
| `call:accepted` (caller) | `{ callRoomId, config: { urls, credential } }` |
| `call:accepted` (callee) | same + `ciphertext`, `callerDeviceId` |
| `call:already:accepted` | `{ callRoomId }` |
| `call:accepted:by:another:device` | `{ callRoomId }` |
| `call:already:accepted:by:this:device` | `{ callRoomId }` |
| `call:join:with-webrtc:ack` | `{ callRoomId, routerRtpCapabilities, sendTransport, recvTransport, existingProducers }` |
| `call:connect:webrtc:ack` | `{ transports: [{ transportId, connected }] }` |
| `call:restart:ice:ack` | `{ success, callRoomId, transportId, iceParameters? }` |
| `call:produce:ack` | `{ producerId }` |
| `call:new:producer` | `{ producerId, kind }` |
| `call:consume:ack` | `{ id, producerId, kind, rtpParameters }` |
| `call:set:preferred:layers:ack` | `{ success, spatialLayer, temporalLayer }` |
| `call:get:producers:ack` | `{ producers: [{ producerId, peerId, kind }] }` |
| `call:mute:toggle:ack` | `{ callRoomId, muted }` |
| `call:status:ack` | `{ callType, chatType, status, callerId, calleeId }` |
| `call:muted` | `{ callRoomId, deviceId, kind }` |
| `call:unmuted` | `{ callRoomId, deviceId, kind }` |
| `call:reconnected` | `{ callRoomId }` |
| `call:ended` | `{ callRoomId, userId }` |
| `call:notfound` | `{ callRoomId }` |
| `call:peer:connection:quality` | `{ callRoomId, deviceId, status }` (`poor` \| `good`) |

---

## 12. Related: Media Service NATS (not a socket event — with one exception)

The media service publishes lifecycle messages on NATS subject
`media.events.>` (`NATS_MEDIA_EVENT_SUBJECT`). The gateway's
`mediaevent` handler **logs** every type (OpenTelemetry slog).

**Forwarded to sockets** (the only exception):

| NATS `type` | Socket event | `data.status` |
| --- | --- | --- |
| `producer.quality.degraded` | `call:peer:connection:quality` | `poor` |
| `producer.quality.recovered` | `call:peer:connection:quality` | `good` |

Fan-out is `ListCallMembers(roomId, exclude = deviceId)` then
`RouteToDevice` per remaining member. Empty `roomId`/`deviceId`, Redis
failure, or no other members → log and drop; never panic. This is **not**
a general NATS→Socket bridge.

**Still log-only** (do not confuse with call events): `room.created`,
`peer.joined`, `peer.left`, `producer.added`, `ice.state.failed`, and
every other type. `media.events.peer.joined` is not
`call:join:with-webrtc`.

Handler stays thin (decode + log + map type → quality). Fan-out lives in
`callpeerconnectionquality.Service` (`ListCallMembers` + `RouteToDevice`).

### Media gRPC used by call handlers

| RPC | Handlers |
| --- | --- |
| `CreateRoom` | `call:join:with-webrtc` |
| `CreateWebRtcTransport` | `call:join:with-webrtc` (send + recv) |
| `ConnectWebRtcTransport` | `call:connect:webrtc` |
| `RestartIce` | `call:restart:ice` |
| `Produce` | `call:produce` |
| `Consume` | `call:consume` |
| `SetConsumerPreferredLayers` | `call:set:preferred:layers` |
| `GetProducers` | `call:join:with-webrtc` (non-fatal), `call:get:producers` |
| `MuteProducer` / `UnmuteProducer` | `call:mute:toggle` |
| `LeaveRoom` | `call:join:with-webrtc` (cleanup), `call:reconnected`, `call:leaved` |
| `CoturnConfig` | `call:accept` |
| **`EndRoom`** | **unused** by this gateway |

---

## 13. Known gaps (code vs intent)

- **`call:rejected` and `call:accept` skip `IsCallee`.** `call:accept` is
  the more serious gap (TURN). Copy the check from `call:ringing:accepted`.
- **`call:join:with-webrtc` skips `IsParticipant`.** Membership is not
  required; access is `RequireCall` only.
- **`call:reconnected` skips `IsParticipant`.** `RequireCall` +
  `AllowsAccept()` only — any authenticated user who knows the room id
  can `LeaveRoom` that `deviceId` and fan out `call:reconnected`.
- **No Redis delete** on terminal status — TTL only.
- **`call:leaved` does not send `call:ended` to the leaver.** The leaver
  must tear down locally. `events.go` comments still claim otherwise.
- **`chatType` GROUP** is validated on start; `call:accept` skips the
  single-device gate for GROUP. Leave/end still do not treat GROUP
  differently from DIRECT (status always becomes `ended`).
- **`call:get:producers` is polling**; a producer-added/closed push would
  replace it. `call:join:with-webrtc:ack.existingProducers` covers the
  reconnect poll for new clients.
- **`call:join:with-webrtc` retries create extra transports**
  (`CreateWebRtcTransport` is not idempotent). True request-id dedup is
  Phase 2.
- **`MaxCallStartCiphertextLen` (600)** in `signaling.go` is unused;
  `call:start` ciphertext is validated with `domainciphertext` (max 65536).
- **`media.EndRoom` is unused.** Room teardown is `LeaveRoom` + Redis
  TTL / `UpdateCallStatus(ended)`.

These do not change the wire catalog above; they are implementation caveats
when extending the surface.

---

## 14. Event-name index (`events.go`)

All call constants. Inbound = registered Socket.IO `On(...)`. Outbound =
`envelope.event` on `message`. Dual = both.

| Constant | Wire | Direction |
| --- | --- | --- |
| `CallStart` | `call:start` | inbound |
| `CallRinging` | `call:ringing` | outbound |
| `CallIncoming` | `call:incoming` | outbound |
| `CallRingingAccepted` | `call:ringing:accepted` | dual |
| `CallBusy` | `call:busy` | outbound (`{ calleeId }` when callee has blocked caller) |
| `CallNotAllowed` | `call:not:allowed` | outbound (`{ calleeId }` when callee's calls-privacy refuses caller) |
| `CallRejected` | `call:rejected` | dual |
| `CallNotFound` | `call:notfound` | outbound (`status: success`) |
| `CallAccept` | `call:accept` | inbound |
| `CallAccepted` | `call:accepted` | outbound |
| `CallAlreadyAccepted` | `call:already:accepted` | outbound |
| `CallAcceptedByAnotherDevice` | `call:accepted:by:another:device` | outbound |
| `CallAlreadyAcceptedByThisDevice` | `call:already:accepted:by:this:device` | outbound |
| `CallJoinWithWebRTC` | `call:join:with-webrtc` | inbound |
| `CallJoinWithWebRTCAck` | `call:join:with-webrtc:ack` | outbound |
| `CallConnectWebRtc` | `call:connect:webrtc` | inbound |
| `CallConnectWebRtcAck` | `call:connect:webrtc:ack` | outbound |
| `CallRestartIce` | `call:restart:ice` | inbound |
| `CallRestartIceAck` | `call:restart:ice:ack` | outbound |
| `CallProduce` | `call:produce` | inbound |
| `CallProduceAck` | `call:produce:ack` | outbound |
| `CallNewProducer` | `call:new:producer` | outbound |
| `CallConsume` | `call:consume` | inbound |
| `CallConsumeAck` | `call:consume:ack` | outbound |
| `CallSetPreferredLayers` | `call:set:preferred:layers` | inbound |
| `CallSetPreferredLayersAck` | `call:set:preferred:layers:ack` | outbound |
| `CallGetProducers` | `call:get:producers` | inbound |
| `CallGetProducersAck` | `call:get:producers:ack` | outbound |
| `CallMuteToggle` | `call:mute:toggle` | inbound |
| `CallMuteToggleAck` | `call:mute:toggle:ack` | outbound |
| `CallMuted` | `call:muted` | outbound |
| `CallUnmuted` | `call:unmuted` | outbound |
| `CallPeerConnectionQuality` | `call:peer:connection:quality` | outbound only (NATS) |
| `CallReconnected` | `call:reconnected` | dual |
| `CallLeaved` | `call:leaved` | inbound |
| `CallEnded` | `call:ended` | outbound |
| `CallStatus` | `call:status` | inbound |
| `CallStatusAck` | `call:status:ack` | outbound |

Gone inbound names (no `On`): `call:join`, `call:create:webrtc`,
`call:mute`, `call:unmute`.

### Redis writes by inbound event

| Event | Redis |
| --- | --- |
| `call:start` | `CreateCall` + `AddCallMember` (caller) |
| `call:rejected` | `UpdateCallStatus(rejected)` |
| `call:accept` | DIRECT: `ClaimDirectAccept` (Lua) + `UpdateCallStatus(inprogress)`, `RemoveCallMember` on failure. GROUP: `UpdateCallStatus(inprogress)` + `AddCallMember` |
| `call:leaved` | `RemoveCallMember` + `UpdateCallStatus(ended)` |
| all others | **none** (read-only `RequireCall` / `RequireCallMember` / `ListCallMembers`, or NATS quality read) |
