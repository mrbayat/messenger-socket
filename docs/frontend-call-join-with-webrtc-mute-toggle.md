# Frontend: `call:join:with-webrtc` and `call:mute:toggle`

Implementation spec for the two new call events. Use this instead of the
legacy split events listed below.

**Audience.** Frontend / mobile call clients.

**Wire rules (same as every other call event):**

- Inbound: emit the Socket.IO event **name** with **one JSON argument**.
- Outbound: the gateway never emits on the call event name. Listen on the
  fixed channel `message`. The real event is inside the envelope:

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
  `iceCandidates`, `dtlsParameters`, `rtpParameters`) are **JSON strings**,
  not nested objects. `JSON.parse` them on the client.

---

## What replaced what

New clients must switch. `call:join` and `call:create:webrtc` have been
**removed** — join is only `call:join:with-webrtc`. `call:mute` and
`call:unmute` have been **removed** — mute/unmute is only
`call:mute:toggle`.

| New event (send this) | Replaces (stop sending) | Still listen for |
| --- | --- | --- |
| `call:join:with-webrtc` | `call:join` **and** both `call:create:webrtc` (`send` + `recv`) | `call:join:with-webrtc:ack` instead of `call:join:ack` and `call:create:webrtc:ack` |
| (same ack also carries producers) | `call:get:producers` **on join / reconnect** | `existingProducers` on the ack instead of `call:get:producers:ack` |
| `call:mute:toggle` | `call:mute` **and** `call:unmute` | `call:mute:toggle:ack` to the sender; `call:muted` / `call:unmuted` to others |

**Not replaced** (keep using):

| Event | Why it stays |
| --- | --- |
| `call:connect:webrtc` | DTLS handshake is still a separate step after the combined join |
| `call:produce` / `call:consume` | Publish / subscribe are unchanged |
| `call:set:preferred:layers` | Optional layer cap after consume |
| `call:reconnected` | Send this **before** re-joining after a media drop |
| `call:new:producer` | Live producer announcements after you are already in the call |
| `call:muted` / `call:unmuted` | Other members still receive these after a toggle |

---

## 1. `call:join:with-webrtc`

### Replaces

One round-trip instead of three:

```
OLD
  call:join                  →  call:join:ack { callRoomId, routerRtpCapabilities }
  call:create:webrtc {send}  →  call:create:webrtc:ack { id, direction, ice… }
  call:create:webrtc {recv}  →  call:create:webrtc:ack { id, direction, ice… }
  call:get:producers         →  call:get:producers:ack { producers }   // on join / reconnect

NEW
  call:join:with-webrtc      →  call:join:with-webrtc:ack
                                { callRoomId, routerRtpCapabilities,
                                  sendTransport, recvTransport, existingProducers }
```

Do **not** emit `call:join` or `call:create:webrtc` — those events are
gone. `CreateWebRtcTransport` is **not idempotent**: retrying
`call:join:with-webrtc` creates extra transports.

### When to send

After `call:accepted` (both caller and callee).

On reconnect: `call:reconnected` first, then `call:join:with-webrtc`
(fresh peer + both transports + other peers' producers).

### Inbound (client → server)

Event name: `call:join:with-webrtc`

```json
{
  "callRoomId": "018f1234-5678-7890-abcd-ef1234567890"
}
```

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `callRoomId` | string (UUIDv7) | yes | No `direction`. Server always creates **both** send and recv. |

Empty / missing `callRoomId` → `BAD_REQUEST`.

### Success outbound

Listen on `message` for `event: "call:join:with-webrtc:ack"`.
Delivered **only to the joining socket** (`status: "success"`).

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
| `routerRtpCapabilities` | string | Feed to `device.load({ routerRtpCapabilities: JSON.parse(...) })`. Same blob as old `call:join:ack`. |
| `sendTransport` / `recvTransport` | object | ICE/DTLS fields (`id`, `iceParameters`, `iceCandidates`, `dtlsParameters`), **without** `direction` (the key already says send vs recv). Use `id` as `transportId` on `call:connect:webrtc` and `call:produce`. |
| `existingProducers` | array | Same item shape as `call:get:producers:ack.producers`. Empty room is `[]`, never `null`. `kind` is `audio` \| `video`. `peerId` is media-owned (typically the producing device). |

Client steps after the ack:

1. `device.load` with `routerRtpCapabilities`.
2. Create local send + recv mediasoup transports from the two descriptors.
3. `call:connect:webrtc` with **both** transport ids (exactly two entries).
4. `call:produce` on the send transport.
5. `call:consume` each entry in `existingProducers` (and later
   `call:new:producer` for live ones).

`call:connect:webrtc` inbound (unchanged):

```json
{
  "callRoomId": "...",
  "transports": [
    { "transportId": "<sendTransport.id>", "dtlsParameters": "{...}" },
    { "transportId": "<recvTransport.id>", "dtlsParameters": "{...}" }
  ]
}
```

### Failures

| Case | What you receive | Client action |
| --- | --- | --- |
| Decode / validation | `message` envelope `event: "BAD_REQUEST"`, `status: "error"` | Fix payload; do not retry the same bad body |
| Call missing / expired / no access | `event: "call:notfound"`, `status: "success"`, `data: { "callRoomId": "..." }` | Tear down UI. This is **not** an error envelope |
| Media / transport failure | `event: "INTERNAL_SERVER_ERROR"`, `status: "error"` | Treat as failed join. Retry creates extra transports — prefer `call:reconnected` then a single new `call:join:with-webrtc` |

`call:notfound` uses `status: "success"` on purpose (access failures collapse
to one shape so call existence cannot be probed). Switch on `envelope.event`,
not only `status`.

Error envelope `data`:

```json
{
  "code": "BAD_REQUEST",
  "message": "The request was invalid."
}
```

`code` is stable. `message` is generic; never field-level.

### Sequence (new path)

```
Caller/Callee  already has callRoomId from call:accepted

Each party  →  call:join:with-webrtc   { callRoomId }
            ←  call:join:with-webrtc:ack
                 { callRoomId, routerRtpCapabilities,
                   sendTransport, recvTransport, existingProducers }

Each party  →  call:connect:webrtc     { callRoomId, transports: [send, recv] }
            ←  call:connect:webrtc:ack { transports: [{ transportId, connected }] }

Publisher   →  call:produce            { transportId: sendTransport.id, … }
            ←  call:produce:ack        { producerId }
Others      ←  call:new:producer       { producerId, kind }

Listener    →  call:consume            for each existingProducers[] item
               and for later call:new:producer
```

---

## 2. `call:mute:toggle`

### Replaces

One event for mute and unmute (`call:mute` / `call:unmute` no longer exist):

```
OLD
  mute    →  call:mute    { producerId, callRoomId }   →  others get call:muted
  unmute  →  call:unmute  { producerId, callRoomId }   →  others get call:unmuted

NEW
  mute    →  call:mute:toggle { producerId, callRoomId, muted: true }
          ←  call:mute:toggle:ack { callRoomId, muted: true }   (sender)
          →  others get call:muted
  unmute  →  call:mute:toggle { producerId, callRoomId, muted: false }
          ←  call:mute:toggle:ack { callRoomId, muted: false }  (sender)
          →  others get call:unmuted
```

`call:mute` and `call:unmute` are no longer handled. Outbound names for
**other** participants stay `call:muted` / `call:unmuted`.

### When to send

After you have a `producerId` from `call:produce:ack` (or the producer you
own).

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
| `producerId` | string | yes | From `call:produce:ack` |
| `callRoomId` | string (UUIDv7) | yes | |
| `muted` | boolean | yes | `true` = mute, `false` = unmute. **Must be present.** Omitting it is `BAD_REQUEST` (JSON `false` is valid; missing is not). |

### Success outbound — ack to the sender

Listen on `message` for `event: "call:mute:toggle:ack"` (`status: "success"`).
Delivered **only to the requesting socket**. Treat this as confirmation
that the media mute/unmute completed — do not wait on `call:muted` /
`call:unmuted` (those go to **other** members only).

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
| `muted` | boolean | Echo of the inbound flag (`true` = muted, `false` = unmuted) |

Other call members (your device excluded) receive, on `message`:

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

Payload is only `callRoomId` — map it to the producer you already track
for that room.

### Failures

| Case | What you receive | Client action |
| --- | --- | --- |
| Decode / missing `muted` / missing ids | `BAD_REQUEST` | Fix payload; revert optimistic mute |
| Not a call member / room gone | `call:notfound` `{ callRoomId }` (`status: "success"`) | Revert optimistic mute; leave call UI if the room is gone |
| Media RPC failure / `success: false` | `INTERNAL_SERVER_ERROR` | Revert optimistic mute; no `call:mute:toggle:ack` and no `call:muted` / `call:unmuted` was sent |

You are a member only after a successful `call:accept` (callee) / start
(caller). Mute before membership → `call:notfound`.

### Listener checklist

| Role | Listen for |
| --- | --- |
| Sender of toggle | `call:mute:toggle:ack` on success. Also `BAD_REQUEST`, `INTERNAL_SERVER_ERROR`, `call:notfound`. |
| Other members | `call:muted` / `call:unmuted`. |

---

## Migration checklist

- [ ] After `call:accepted`, send **one** `call:join:with-webrtc` (do not
      send `call:join` or `call:create:webrtc` — those events are gone).
- [ ] Handle `call:join:with-webrtc:ack`: load device, build send+recv
      transports, then `call:connect:webrtc` with both ids.
- [ ] Consume `existingProducers` on the ack; keep listening for
      `call:new:producer` afterwards.
- [ ] Do not call `call:get:producers` on this join path (still fine as a
      rare fallback if the array is empty and you know you missed producers).
- [ ] Mute button sends `call:mute:toggle` with an explicit `muted` boolean.
      Do not send `call:mute` / `call:unmute` (those events are gone).
- [ ] Confirm mute from `call:mute:toggle:ack` `{ callRoomId, muted }` on
      the sending socket. Keep handling `call:muted` / `call:unmuted` from
      other devices.
- [ ] Optimistic mute UI; revert on `BAD_REQUEST`, `call:notfound`, or
      `INTERNAL_SERVER_ERROR`.
- [ ] Reconnect: `call:reconnected` → `call:join:with-webrtc` (do not reuse
      stale transport ids).
