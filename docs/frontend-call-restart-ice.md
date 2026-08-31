# Frontend: `call:restart:ice`

Implementation spec for a **short ICE blip** while the call is already
connected. Hand this to the call/WebRTC client team.

**Audience.** Frontend / mobile call clients.

Related: `docs/frontend-call-join-with-webrtc-mute-toggle.md` (join /
connect / produce / mute). Full catalog: `docs/call-events.md`.

---

## What this event is

`call:restart:ice` refreshes ICE credentials on **one existing mediasoup
transport**. The server does **not** leave the media room, does **not**
create a new transport, and does **not** write Redis.

Use it when:

- the call is already in progress
- the local `RTCPeerConnection` / mediasoup `Transport` is **still alive**
- ICE only went `disconnected` (or a brief `failed` you still consider
  recoverable)
- you still have the same `transportId` from `call:join:with-webrtc:ack`

Do **not** use it as a replacement for `call:reconnected`.

| Path | When | What the server does | What you do next |
| --- | --- | --- | --- |
| **Short** — `call:restart:ice` | PC/transport still alive; ICE blip | `RestartIce` on that `transportId` | `JSON.parse(iceParameters)` and apply to **that** transport |
| **Long** — `call:reconnected` | PC closed / transport gone / restart ack `success: false` | `LeaveRoom` (stale peer); fan-out `call:reconnected` to others | New `call:join:with-webrtc` → `call:connect:webrtc` → produce/consume. **Do not reuse** old transport ids |

`call:reconnected` is unchanged. Keep sending it on a full media drop.

---

## Wire rules (same as other call events)

- **Inbound:** emit the Socket.IO event **name** `call:restart:ice` with
  **one JSON argument**.
- **Outbound:** listen on the fixed channel `message`. The real event is
  inside the envelope (`event`, `status`, `data`).
- `userId` / `deviceId` are **never** in the payload. Session supplies them.
- `callRoomId` is a **UUIDv7**. Echo the same id you already have from
  `call:accepted` / join ack.
- `iceParameters` is an **opaque JSON string**, not a nested object.
  `JSON.parse` it before handing it to mediasoup.
- Switch on `envelope.event`, not only `status`. `call:notfound` uses
  `status: "success"` on purpose.

Error envelopes:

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

`code` is stable (`BAD_REQUEST` | `INTERNAL_SERVER_ERROR`). `message` is
generic.

---

## When to send (client decision)

The server does not detect ICE state. You decide. Typical signals on an
**already-connected** send or recv transport:

| Local signal | Send |
| --- | --- |
| `iceConnectionState` / `connectionState` → `disconnected` (and it stays there briefly) | `call:restart:ice` for **that** transport |
| mediasoup `Transport` `icestatechange` → `disconnected` | same |
| PC / transport `closed`, or you already tore it down | **do not** restart — `call:reconnected` then join |
| Restart ack `success: false` | **do not** retry restart — full reconnect path |
| You are still ringing (no `call:accept` yet) | **do not** send — you have no transport; you are not a member |

One inbound event = **one** `transportId`. If both send and recv need a
refresh, emit **twice** (once per id). Do not batch them.

Debounce / single-flight per `transportId`: ignore overlapping
`disconnected` while a restart for that id is in flight.

---

## Inbound (client → server)

Event name: `call:restart:ice`

```json
{
  "callRoomId": "018f1234-5678-7890-abcd-ef1234567890",
  "transportId": "<sendTransport.id or recvTransport.id>"
}
```

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `callRoomId` | string (UUIDv7) | yes | Empty / whitespace / non-v7 → `BAD_REQUEST` |
| `transportId` | string | yes | Mediasoup id from the join ack (`sendTransport.id` or `recvTransport.id`). **Not** a UUIDv7. Empty / whitespace → `BAD_REQUEST` |

Guard: you must already be a call member (`RequireCallMember`) — after
`call:accept` (callee) or start (caller). Missing room or not a member →
`call:notfound`.

No other fields. Do not send ICE/DTLS blobs inbound.

---

## Outbound (server → this socket only)

Listen on `message` for `event: "call:restart:ice:ack"`.
**No fan-out.** Other participants do not receive this.

`status` is `"success"` for both outcomes below. Branch on `data.success`,
not on envelope `status`.

### Success — apply new ICE on the same transport

```json
{
  "event": "call:restart:ice:ack",
  "status": "success",
  "data": {
    "success": true,
    "callRoomId": "018f1234-5678-7890-abcd-ef1234567890",
    "transportId": "send-transport-id",
    "iceParameters": "{\"iceLite\":true,\"password\":\"…\",\"usernameFragment\":\"…\"}"
  }
}
```

| Field | Type | Notes |
| --- | --- | --- |
| `success` | `true` | Fresh ICE is in `iceParameters` |
| `callRoomId` | string | Echo |
| `transportId` | string | Echo of the transport you asked about |
| `iceParameters` | string | Opaque JSON. Present only when `success` is true. Never log it |

Apply (mediasoup-client):

```ts
const iceParameters = JSON.parse(ack.data.iceParameters);
await transport.restartIce({ iceParameters });
```

`transport` is the **same** send or recv transport whose `id` matches
`ack.data.transportId`. Do not create a new transport. Do not
`device.load()` again. Do not re-`produce` / re-`consume` just because ICE
restarted.

### Gone — this transport is no longer valid

```json
{
  "event": "call:restart:ice:ack",
  "status": "success",
  "data": {
    "success": false,
    "callRoomId": "018f1234-5678-7890-abcd-ef1234567890",
    "transportId": "send-transport-id"
  }
}
```

`iceParameters` is omitted.

This is **not** an error envelope. Media said the transport / peer / room
is gone (`NOT_FOUND` / `FAILED_PRECONDITION` / `INVALID_ARGUMENT`).

**Client action:** abandon the live PC. Run the full path:

```
call:reconnected  { callRoomId }
    → call:join:with-webrtc  { callRoomId }     // new sendTransport / recvTransport
    → call:connect:webrtc
    → call:produce / call:consume
```

Do **not** reuse the old `transportId`. Do **not** retry `call:restart:ice`
on that id.

---

## Other failures

| Case | What you receive | Client action |
| --- | --- | --- |
| Decode / empty `transportId` / bad `callRoomId` | `BAD_REQUEST` | Fix payload. Do not full-reconnect solely for this |
| Not a member / room gone | `call:notfound` `{ callRoomId }` (`status: "success"`) | Tear down call UI; room is not usable for media |
| Media service unreachable / unexpected gRPC | `INTERNAL_SERVER_ERROR` | **Transient.** Retry `call:restart:ice` on the same `transportId` (backoff). If retries exhaust, fall back to `call:reconnected` |

Match ack to the request with `data.transportId` (and `callRoomId`) if you
may have two restarts in flight (send + recv).

---

## Sequence

### Short blip (happy)

```
Already in call; sendTransport + recvTransport connected

Local ICE on send transport → disconnected

Client  →  call:restart:ice          { callRoomId, transportId: send.id }
        ←  call:restart:ice:ack      { success: true, transportId, iceParameters }
Client     JSON.parse(iceParameters)
           sendTransport.restartIce({ iceParameters })

(repeat independently for recv if that transport also blipped)
```

### Restart not possible (full reconnect)

```
Client  →  call:restart:ice          { callRoomId, transportId }
        ←  call:restart:ice:ack      { success: false, callRoomId, transportId }

Client  →  call:reconnected          { callRoomId }
        →  call:join:with-webrtc     { callRoomId }
        ←  call:join:with-webrtc:ack { sendTransport, recvTransport, … }
        →  call:connect:webrtc       { callRoomId, transports: [send, recv] }
        →  call:produce / call:consume
```

---

## TypeScript (wire shapes)

```ts
type CallRestartIcePayload = {
  callRoomId: string;
  transportId: string;
};

type CallRestartIceAckData = {
  success: boolean;
  callRoomId: string;
  transportId: string;
  iceParameters?: string; // JSON string; only when success === true
};
```

Envelope you already handle for every call ack:

```ts
type MessageEnvelope<T> = {
  event: string;
  status: "success" | "error" | "warning" | "info";
  data: T;
};
```

---

## Do not

- Do not send `userId` or `deviceId`.
- Do not send both transports in one payload — there is no `transports[]`.
- Do not parse `iceParameters` as anything other than JSON, and do not log it.
- Do not treat `data.success === false` as `INTERNAL_SERVER_ERROR`.
- Do not treat `call:notfound` as a retryable ICE blip.
- Do not notify other participants; they never see this event.
- Do not skip `call:reconnected` when the PC is actually dead.

---

## Checklist

- [ ] On ICE `disconnected` with a live transport, emit `call:restart:ice`
      `{ callRoomId, transportId }` (once per transport that blipped).
- [ ] Listen on `message` for `call:restart:ice:ack`. Branch on
      `data.success`.
- [ ] `success: true` → `JSON.parse(iceParameters)` →
      `transport.restartIce({ iceParameters })` on the matching transport.
- [ ] `success: false` → `call:reconnected` → `call:join:with-webrtc` →
      connect → produce/consume. Drop old transport ids.
- [ ] `INTERNAL_SERVER_ERROR` → retry restart (transient). Then fall back
      to full reconnect if it keeps failing.
- [ ] `BAD_REQUEST` → fix payload.
- [ ] `call:notfound` → leave call UI.
- [ ] Single-flight / debounce per `transportId`.
- [ ] Keep the existing long-drop path: `call:reconnected` first, never
      reuse stale transports.
