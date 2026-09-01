# Frontend: join, connect, produce, mute

Implementation spec for the current call media path after `call:accepted`.

**Audience.** Frontend / mobile call clients.

---

## Wire rules

- **Inbound:** emit the Socket.IO event **name** with **one JSON argument**.
- **Outbound:** the gateway never emits on the call event name. Listen on
  the fixed channel `message`. The real event is inside the envelope:

```json
{
  "event": "call:join:with-webrtc:ack",
  "status": "success",
  "data": { }
}
```

- `userId` / `deviceId` are **never** sent in the payload. They come from
  the authenticated socket session.
- `callRoomId` is a server-generated **UUIDv7** (from `call:start` /
  `call:ringing` / `call:incoming` / `call:accepted`). Echo it as-is.
- Opaque mediasoup blobs (`routerRtpCapabilities`, `iceParameters`,
  `iceCandidates`, `dtlsParameters`, `rtpParameters`, `rtpCapabilities`)
  are **JSON strings**, not nested objects. `JSON.parse` them on the client.
- Switch on `envelope.event`, not only `status`. `call:notfound` uses
  `status: "success"` on purpose so call existence cannot be probed.

Error envelopes (`BAD_REQUEST`, `INTERNAL_SERVER_ERROR`) look like:

```json
{
  "event": "BAD_REQUEST",
  "status": "error",
  "data": {
    "code": "BAD_REQUEST",
    "message": "The request was invalid."
  }
}
```

`code` is stable. `message` is generic; never field-level.

---

## Direct call: one device may accept

On **DIRECT** calls, only the first of the callee's devices that sends
`call:accept` is allowed in. **GROUP** is unchanged.

Listen on `message` and switch on `envelope.event`:

| Event | `status` | When | Client action |
| --- | --- | --- | --- |
| `call:accepted` | `success` | This device won accept | Continue into join/media |
| `call:accepted:by:another:device` | `success` | Another of **your** devices accepted while this one was still ringing | Close incoming UI, stop ringing. Do **not** Reject/Cancel. Do **not** join |
| `call:already:accepted` | `success` | This device sent `call:accept` after another device already accepted | Close incoming UI. Do **not** enter the call |
| `call:already:accepted:by:this:device` | `success` | This device sent `call:accept` again | Ignore; already in the call. `{ callRoomId }` in `data` |

All four carry `{ callRoomId }` (accept success also has TURN `config`).

---

## What replaced what

These inbound events have been **removed from the server**. Sending them
does nothing.

| New event (send this) | Removed (do not send) | What you listen for now |
| --- | --- | --- |
| `call:join:with-webrtc` | `call:join` | `call:join:with-webrtc:ack` instead of `call:join:ack` |
| (same event also creates both transports) | `call:create:webrtc` (`send` **and** `recv`) | `sendTransport` / `recvTransport` on the ack instead of two `call:create:webrtc:ack` |
| (same ack also carries producers) | `call:get:producers` **on join / reconnect** | `existingProducers` on the ack instead of `call:get:producers:ack` |
| `call:mute:toggle` | `call:mute` **and** `call:unmute` | `call:mute:toggle:ack` to the **sender**; `call:muted` / `call:unmuted` to **others** |

`call:get:producers` is **not** deleted. Keep it as a rare poll fallback
if `existingProducers` is empty and you know you missed producers. Do not
call it on the normal join / reconnect path.

### Not removed

| Event | Status |
| --- | --- |
| **`call:produce`** | **Stays.** Still required after connect to publish audio/video. Not deleted. |
| `call:connect:webrtc` | Stays, but the **payload changed** (see §2). One event, exactly two transports. |
| `call:consume` | Stays. Subscribe to `existingProducers` and later `call:new:producer`. |
| `call:set:preferred:layers` | Stays. Optional layer cap after consume. |
| `call:reconnected` | Stays. Send **before** re-joining after a **long** media drop (dead PC). |
| `call:restart:ice` | **New.** Short ICE blip on a **live** transport. See `docs/frontend-call-restart-ice.md`. Does **not** replace `call:reconnected`. |
| `call:peer:connection:quality` | **New, outbound-only.** Another member's **video** uplink went `poor` / `good`. See `docs/frontend-call-peer-connection-quality.md`. Listen; do not emit. |
| `call:new:producer` | Stays. Live producer announcements after you are already in the call. |
| `call:muted` / `call:unmuted` | Stays. Other members still receive these after a toggle. |

---

## 1. `call:join:with-webrtc`

Replaces `call:join` + both `call:create:webrtc` (`send` and `recv`).
On join / reconnect it also replaces `call:get:producers`.

```
REMOVED
  call:join                  →  call:join:ack { callRoomId, routerRtpCapabilities }
  call:create:webrtc {send}  →  call:create:webrtc:ack { id, direction, ice… }
  call:create:webrtc {recv}  →  call:create:webrtc:ack { id, direction, ice… }
  call:get:producers         →  call:get:producers:ack { producers }   // on join / reconnect

CURRENT
  call:join:with-webrtc      →  call:join:with-webrtc:ack
                                { callRoomId, routerRtpCapabilities,
                                  sendTransport, recvTransport, existingProducers }
```

`CreateWebRtcTransport` is **not idempotent**. Retrying this event creates
extra transports. Prefer `call:reconnected` then a single new join.

### When to send

After `call:accepted` (caller and callee).

On reconnect: `call:reconnected` first, then `call:join:with-webrtc`
(fresh peer + both transports + other peers' producers). Do not reuse
stale transport ids.

### Inbound (client → server)

Event name: `call:join:with-webrtc`

```json
{
  "callRoomId": "018f1234-5678-7890-abcd-ef1234567890"
}
```

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `callRoomId` | string (UUIDv7) | yes | No `direction`. Server always creates **both** send and recv. Empty / whitespace / non-UUIDv7 → `BAD_REQUEST`. |

Guard: room must exist (`RequireCall`). Membership is **not** required
(membership is recorded on accept, not join).

### Success outbound

Listen on `message` for `event: "call:join:with-webrtc:ack"`.
Delivered **only to the joining socket**.

```json
{
  "event": "call:join:with-webrtc:ack",
  "status": "success",
  "data": {
    "callRoomId": "018f1234-5678-7890-abcd-ef1234567890",
    "routerRtpCapabilities": "{...}",
    "sendTransport": {
      "id": "send-transport-id",
      "iceParameters": "{...}",
      "iceCandidates": "[...]",
      "dtlsParameters": "{...}"
    },
    "recvTransport": {
      "id": "recv-transport-id",
      "iceParameters": "{...}",
      "iceCandidates": "[...]",
      "dtlsParameters": "{...}"
    },
    "existingProducers": [
      {
        "producerId": "...",
        "peerId": "...",
        "kind": "audio"
      }
    ]
  }
}
```

| Field | Type | Notes |
| --- | --- | --- |
| `routerRtpCapabilities` | string | `device.load({ routerRtpCapabilities: JSON.parse(...) })` |
| `sendTransport` / `recvTransport` | object | `id`, `iceParameters`, `iceCandidates`, `dtlsParameters`. No `direction` (the key already says send vs recv). Use `id` as `transportId` on `call:connect:webrtc` and `call:produce`. |
| `existingProducers` | array | Same item shape as `call:get:producers:ack.producers`. Empty room is `[]`, never `null`. `kind` is `audio` \| `video`. `peerId` is media-owned (typically the producing device). GetProducers failure still acks with `[]`. |

Client steps after the ack:

1. `device.load` with `routerRtpCapabilities`.
2. Create local send + recv mediasoup transports from the two descriptors.
3. `call:connect:webrtc` with **both** transport ids (exactly two entries).
4. `call:produce` on the **send** transport (`call:produce` is still required).
5. `call:consume` each entry in `existingProducers`, and later each
   `call:new:producer`.

### Failures

| Case | What you receive | Client action |
| --- | --- | --- |
| Decode / validation | `BAD_REQUEST` | Fix payload; do not retry the same bad body |
| Call missing / expired | `call:notfound` `{ callRoomId }` (`status: "success"`) | Tear down UI |
| CreateRoom / transport RPC failure or empty transport id | `INTERNAL_SERVER_ERROR` | Failed join. Server runs `LeaveRoom` cleanup after a transport failure. Retry via `call:reconnected` then one new `call:join:with-webrtc` |

---

## 2. `call:connect:webrtc`

Not replaced. Payload **changed**: connect **both** send and recv in
**one** event. Do not send a single `{ transportId, dtlsParameters }`
object.

Exactly **two** transports (send + recv). Duplicate `transportId` after
trim → `BAD_REQUEST`. `dtlsParameters` is required as a non-empty string;
the gateway does not parse DTLS.

### When to send

Immediately after `call:join:with-webrtc:ack`, once local mediasoup
transports have DTLS parameters.

### Inbound (client → server)

Event name: `call:connect:webrtc`

```json
{
  "callRoomId": "018f1234-5678-7890-abcd-ef1234567890",
  "transports": [
    {
      "transportId": "<sendTransport.id>",
      "dtlsParameters": "{...}"
    },
    {
      "transportId": "<recvTransport.id>",
      "dtlsParameters": "{...}"
    }
  ]
}
```

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `callRoomId` | string (UUIDv7) | yes | Same room as the join ack |
| `transports` | array length **2** | yes | One send, one recv. Order does not matter; ids must be distinct |
| `transports[].transportId` | string | yes | `sendTransport.id` / `recvTransport.id` from the join ack |
| `transports[].dtlsParameters` | string | yes | Opaque JSON string from the local transport. Never a nested object |

Guard: `RequireCallMember` (you must already be a recorded call member —
after `call:accept` / start). Missing room or not a member →
`call:notfound`.

The two `ConnectWebRtcTransport` RPCs run **concurrently**. Any RPC
error → `INTERNAL_SERVER_ERROR` (no ack).

### Success outbound

Listen on `message` for `event: "call:connect:webrtc:ack"`.
Delivered **only to the requesting socket**.

```json
{
  "event": "call:connect:webrtc:ack",
  "status": "success",
  "data": {
    "transports": [
      { "transportId": "send-transport-id", "connected": true },
      { "transportId": "recv-transport-id", "connected": true }
    ]
  }
}
```

| Field | Type | Notes |
| --- | --- | --- |
| `transports` | array | Same order as inbound. One entry per connected transport |
| `transports[].transportId` | string | Echo of the inbound id (trimmed) |
| `transports[].connected` | boolean | Forwarded from media. **`false` is not turned into an error.** The client decides how to handle it |

### Failures

| Case | What you receive | Client action |
| --- | --- | --- |
| Decode / not exactly 2 transports / missing ids / duplicate ids / empty DTLS / bad `callRoomId` | `BAD_REQUEST` | Fix payload |
| Not a member / room gone | `call:notfound` `{ callRoomId }` | Tear down or re-join |
| Media RPC error | `INTERNAL_SERVER_ERROR` | Treat connect as failed; do not produce yet |

---

## 3. `call:produce` — still required

**Not removed.** After both transports are connected, publish with
`call:produce` on the **send** transport. There is no combined
join+produce event.

### Inbound (client → server)

Event name: `call:produce`

```json
{
  "transportId": "<sendTransport.id>",
  "callRoomId": "018f1234-5678-7890-abcd-ef1234567890",
  "kind": "audio",
  "rtpParameters": "{...}"
}
```

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `transportId` | string | yes | Must be `sendTransport.id` |
| `callRoomId` | string (UUIDv7) | yes | |
| `kind` | `audio` \| `video` | yes | Lowercase |
| `rtpParameters` | string | yes | Opaque JSON string |

### Success outbound

**Sender** on `message`:

```json
{
  "event": "call:produce:ack",
  "status": "success",
  "data": { "producerId": "..." }
}
```

Keep `producerId` for `call:mute:toggle`.

**Other members** on `message`:

```json
{
  "event": "call:new:producer",
  "status": "success",
  "data": { "producerId": "...", "kind": "audio" }
}
```

They `call:consume` that producer. The producing device does **not**
receive `call:new:producer` for its own produce.

---

## 4. `call:mute:toggle`

Replaces `call:mute` and `call:unmute`. Those events are gone.

```
REMOVED
  mute    →  call:mute    { producerId, callRoomId }   →  others get call:muted
  unmute  →  call:unmute  { producerId, callRoomId }   →  others get call:unmuted

CURRENT
  mute    →  call:mute:toggle { producerId, callRoomId, muted: true }
          ←  call:mute:toggle:ack { callRoomId, muted: true }     (sender only)
             others ← call:muted { callRoomId }

  unmute  →  call:mute:toggle { producerId, callRoomId, muted: false }
          ←  call:mute:toggle:ack { callRoomId, muted: false }    (sender only)
             others ← call:unmuted { callRoomId }
```

### When to send

After you have a `producerId` from `call:produce:ack` (or a producer you
own). You must already be a call member (`call:accept` / start). Mute
before membership → `call:notfound`.

### Inbound (client → server)

Event name: `call:mute:toggle`

```json
{
  "producerId": "producer-id-from-produce-ack",
  "callRoomId": "018f1234-5678-7890-abcd-ef1234567890",
  "muted": true
}
```

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `producerId` | string | yes | Opaque media id from `call:produce:ack`. Trim-empty → `BAD_REQUEST` |
| `callRoomId` | string (UUIDv7) | yes | |
| `muted` | boolean | yes | `true` = mute, `false` = unmute. **Must be present.** JSON `false` is valid; omitting the field is `BAD_REQUEST` |

### Success outbound — sender

Listen on `message` for `event: "call:mute:toggle:ack"`.
Delivered **only to the requesting socket**. This is confirmation that
the media mute/unmute completed. Do **not** wait for `call:muted` /
`call:unmuted` on the sending device — those go to **other** members only.

```json
{
  "event": "call:mute:toggle:ack",
  "status": "success",
  "data": {
    "callRoomId": "018f1234-5678-7890-abcd-ef1234567890",
    "muted": true
  }
}
```

| Field | Type | Notes |
| --- | --- | --- |
| `callRoomId` | string (UUIDv7) | Echo of the inbound room |
| `muted` | boolean | Echo of the inbound flag |

### Success outbound — other members

Your device is excluded. Payload is only `callRoomId` — map it to the
producer you already track for that room.

**Mute** (`muted: true`):

```json
{
  "event": "call:muted",
  "status": "success",
  "data": { "callRoomId": "018f1234-5678-7890-abcd-ef1234567890" }
}
```

**Unmute** (`muted: false`):

```json
{
  "event": "call:unmuted",
  "status": "success",
  "data": { "callRoomId": "018f1234-5678-7890-abcd-ef1234567890" }
}
```

### Failures

| Case | What you receive | Client action |
| --- | --- | --- |
| Decode / missing `muted` / missing ids / bad `callRoomId` | `BAD_REQUEST` | Fix payload; revert optimistic mute |
| Not a member / room gone | `call:notfound` `{ callRoomId }` | Revert; leave call UI if the room is gone |
| Media RPC error / `success: false` | `INTERNAL_SERVER_ERROR` | Revert. No ack and no `call:muted` / `call:unmuted` |

### Listener checklist

| Role | Listen for |
| --- | --- |
| Sender of toggle | `call:mute:toggle:ack`. Also `BAD_REQUEST`, `INTERNAL_SERVER_ERROR`, `call:notfound` |
| Other members | `call:muted` / `call:unmuted` |

---

## Sequence (happy path)

```
Caller/Callee  already has callRoomId from call:accepted

Each party  →  call:join:with-webrtc   { callRoomId }
            ←  call:join:with-webrtc:ack
                 { callRoomId, routerRtpCapabilities,
                   sendTransport, recvTransport, existingProducers }

Each party  →  call:connect:webrtc     { callRoomId, transports: [send, recv] }
            ←  call:connect:webrtc:ack { transports: [{ transportId, connected }, …] }

Publisher   →  call:produce            { transportId: sendTransport.id, kind, rtpParameters, callRoomId }
            ←  call:produce:ack        { producerId }
Others      ←  call:new:producer       { producerId, kind }

Listener    →  call:consume            for each existingProducers[] item
               and for later call:new:producer

Anyone      →  call:mute:toggle        { producerId, callRoomId, muted }
            ←  call:mute:toggle:ack    { callRoomId, muted }     (sender)
Others      ←  call:muted / call:unmuted { callRoomId }
```

Reconnect (long drop / dead PC): `call:reconnected` →
`call:join:with-webrtc` (do not reuse stale transport ids) →
`call:connect:webrtc` → `call:produce` again.

Short ICE blip (PC still alive): `call:restart:ice` per transport — see
`docs/frontend-call-restart-ice.md`. `success: false` on that ack falls
back to the long path above.

---

## Migration checklist

- [ ] Stop sending `call:join` and `call:create:webrtc`. They are gone.
- [ ] After `call:accepted`, send **one** `call:join:with-webrtc`.
- [ ] Handle `call:join:with-webrtc:ack`: load device, build send+recv
      transports.
- [ ] Send `call:connect:webrtc` with **exactly two** entries in
      `transports` (send + recv). Handle ack `{ transports: [{ transportId,
      connected }] }`. `connected: false` is not an error envelope.
- [ ] Still send `call:produce` on the send transport. It is **not**
      removed.
- [ ] Consume `existingProducers` on the join ack; keep listening for
      `call:new:producer`.
- [ ] Do not call `call:get:producers` on this join path (still valid as a
      rare fallback).
- [ ] Mute button sends `call:mute:toggle` with an explicit `muted`
      boolean. Stop sending `call:mute` / `call:unmute`.
- [ ] Confirm mute from `call:mute:toggle:ack` `{ callRoomId, muted }` on
      the sending socket. Keep handling `call:muted` / `call:unmuted`
      from other devices.
- [ ] Optimistic mute UI; revert on `BAD_REQUEST`, `call:notfound`, or
      `INTERNAL_SERVER_ERROR`.
- [ ] Reconnect (long drop): `call:reconnected` → `call:join:with-webrtc`
      → connect → produce.
- [ ] Short ICE blip: `call:restart:ice` (see
      `docs/frontend-call-restart-ice.md`).
