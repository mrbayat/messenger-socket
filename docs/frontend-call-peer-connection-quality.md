# Frontend: `call:peer:connection:quality`

Implementation spec for a **push-only** video-uplink quality hint.
Hand this to the call/WebRTC client team.

**Audience.** Frontend / mobile call clients.

Related: `docs/frontend-call-join-with-webrtc-mute-toggle.md`,
`docs/frontend-call-restart-ice.md`. Full catalog: `docs/call-events.md`.

---

## What this event is

The media service noticed that **another participant's video uplink**
got worse (`poor`) or came back (`good`). The gateway forwards that
to everyone else in the call.

You **do not send** this event. There is no inbound equivalent, no ack,
no RPC from the client. Listen only.

This is **not** ICE restart and **not** reconnect:

| Event | Direction | Meaning |
| --- | --- | --- |
| `call:peer:connection:quality` | server → you | Someone else's **video** uplink quality changed. UI hint. |
| `call:restart:ice` | you → server | **Your** ICE blipped; refresh credentials on a live transport |
| `call:reconnected` | you → server | **Your** PC/media path died; full rejoin |

Do **not** leave the call, recreate transports, or re-produce because
you received this. It is informational.

Always **video**. There is no `kind` field. Audio quality is not
signalled this way.

---

## Wire rules

- **Outbound only.** Listen on the fixed channel `message`. The real
  event is inside the envelope (`event`, `status`, `data`).
- Switch on `envelope.event`, not only envelope `status`.
- Two different fields named `status`:
  - envelope `status` is always `"success"` (this is a notice, not an
    error)
  - `data.status` is the quality: `"poor"` \| `"good"`
- `data.deviceId` is the **peer whose video uplink changed**, not you
  and not the recipient. You never receive this event about your own
  device (the gateway excludes that device from the fan-out).

---

## When you receive it

You are already a call member (after `call:accept` / start + join).
Another member's video producer degraded or recovered.

| `data.status` | Meaning | Typical UI |
| --- | --- | --- |
| `poor` | That peer's video uplink dropped (media-side) | Badge / overlay on **that** participant's video tile (weak connection). Keep rendering whatever video you still have. |
| `good` | That peer's video uplink recovered | Clear the badge for **that** `deviceId` |

Map `data.deviceId` onto the participant you already track (join /
`existingProducers` / `call:new:producer` / your local member list).
If you do not know that device yet, ignore the frame (or stash it until
you see their producer).

Ignore the frame when `data.callRoomId` is not your current call.

---

## Outbound envelope

Listen on `message` for `event: "call:peer:connection:quality"`.

Degraded:

```json
{
  "event": "call:peer:connection:quality",
  "status": "success",
  "data": {
    "callRoomId": "018f1234-5678-7890-abcd-ef1234567890",
    "deviceId": "<peer device whose video uplink is poor>",
    "status": "poor"
  }
}
```

Recovered — same shape, `data.status` is `"good"`:

```json
{
  "event": "call:peer:connection:quality",
  "status": "success",
  "data": {
    "callRoomId": "018f1234-5678-7890-abcd-ef1234567890",
    "deviceId": "<same peer device>",
    "status": "good"
  }
}
```

| Field | Type | Notes |
| --- | --- | --- |
| `callRoomId` | string (UUIDv7) | Room this quality change belongs to |
| `deviceId` | string | Peer device with the changed **video** uplink. Not UUIDv7-required on the wire. Not your device. |
| `status` | `"poor"` \| `"good"` | Quality. **Lowercase.** Not envelope `status`, not room `pending`/`inprogress` |

No `kind`. No `producerId`. No `userId`.

---

## Client logic (suggested)

Keep a map `deviceId → "poor" | "good"` (or a set of poor device ids)
scoped to the current `callRoomId`.

```ts
function onPeerConnectionQuality(data: CallPeerConnectionQualityData) {
  if (data.callRoomId !== currentCallRoomId) return;

  if (data.status === "poor") {
    poorVideoUplink.add(data.deviceId);
  } else if (data.status === "good") {
    poorVideoUplink.delete(data.deviceId);
  }

  renderPeerVideoBadge(data.deviceId); // show iff poorVideoUplink.has(deviceId)
}
```

Last event wins per `deviceId`. A `good` after `poor` must clear the
indicator even if you missed frames in between.

On `call:ended` / `call:leaved` / leaving the UI, drop the map.

This event is **best-effort**. If you join after a peer already went
`poor`, you may not get a historical `poor` until the next change.
Default UI: no badge until you see `poor`.

---

## Sequence

```
Peer A video uplink degrades (media service)
Gateway  →  every other member (not A)
            message { event: "call:peer:connection:quality",
                      status: "success",
                      data: { callRoomId, deviceId: A's device, status: "poor" } }

You (B)     show "poor connection" on A's video tile
            do not restart ICE, do not rejoin, do not emit anything

Peer A video uplink recovers
Gateway  →  every other member
            data.status: "good"

You (B)     hide the badge on A's tile
```

You (A) never receive the event about yourself.

---

## TypeScript (wire shape)

```ts
type PeerConnectionQuality = "poor" | "good";

type CallPeerConnectionQualityData = {
  callRoomId: string;
  deviceId: string;
  status: PeerConnectionQuality;
};

type MessageEnvelope<T> = {
  event: string;
  status: "success" | "error" | "warning" | "info";
  data: T;
};
```

Listen:

```ts
socket.on("message", (env: MessageEnvelope<unknown>) => {
  if (env.event !== "call:peer:connection:quality") return;
  const data = env.data as CallPeerConnectionQualityData;
  onPeerConnectionQuality(data);
});
```

---

## Do not

- Do not emit `call:peer:connection:quality`. There is no handler.
- Do not treat envelope `status: "success"` as “video is fine”. Read
  `data.status`.
- Do not assume `data.deviceId` is your device.
- Do not tear down WebRTC, call `call:restart:ice`, or
  `call:reconnected` because of this event.
- Do not expect a `kind` field or an audio variant.
- Do not expect an ack or an error envelope for this event. Delivery
  is best-effort; a gone socket is a silent no-op on the server.

---

## Checklist

- [ ] Listen on `message` for `call:peer:connection:quality`.
- [ ] Branch on `data.status` (`poor` / `good`), not envelope `status`.
- [ ] Map `data.deviceId` to the other participant's video tile.
- [ ] Ignore frames whose `callRoomId` is not the active call.
- [ ] `poor` → show indicator; `good` → hide it. Last write wins.
- [ ] Clear indicators when the call ends.
- [ ] Do not send anything back. Do not mix this with ICE restart /
      full reconnect.
