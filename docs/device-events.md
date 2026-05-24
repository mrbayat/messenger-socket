# Device-Event Dispatch Substrate (Phase 1)

This is **Phase 1** of the E2EE device-event delivery system. It builds
the minimal foundation that future phases (persistence, ACK tracking,
HELLO + replay, offline-queue, causal ordering) compose on top of.

**Phase 1 is intentionally fire-and-forget. Offline devices are
silently dropped.** That is the documented behavior — persistence and
replay come in later phases.

## What this substrate delivers

- A **per-device monotonic sequence number** via Redis `INCR`. The
  batch variant uses a Redis pipeline so allocating N sequences for a
  fanout is **one** round-trip, not N.
- A **centralized `EventDispatcher`** — the sole entry point for the
  new `device:event` channel. Business services depend on this; they
  do not reach for the Cache port or the Socket.IO server directly.
- **Emits on the project's existing `"message"` Socket.IO channel**
  using the legacy `{event, status, data}` outer envelope —
  unchanged from how existing handlers reach the client. The
  substrate's full envelope (`device_seq`, `event_type`, `payload`,
  `metadata`, `created_at`) lives **inside** `data`. Clients route
  by `data.event` exactly as today; the new fields are additive
  and inert to existing clients until they opt in.
- **Per-device room binding** (`device:{deviceID}`) on IDENTIFY. The
  Socket.IO Redis Adapter routes `io.To(room).Emit(...)` across the
  cluster automatically.
- Two **example services** (`devicemessage`, `devicechat`) demonstrating
  per-device ciphertext fanout via the dispatcher.

## What this substrate does NOT deliver

| Concern | Phase | Reason it's out of scope here |
|---|---|---|
| Persistence (Cassandra / DB) | Phase 2+ | Phase 1 is fire-and-forget |
| Offline-device buffering | Phase 2+ | Same |
| ACK protocol | Phase 3+ | Requires Phase 2's persistence to be useful |
| HELLO / replay on reconnect | Phase 4+ | Requires Phase 2 + Phase 3 |
| `chat_seq` / causal ordering | Future | `device_seq` is delivery-order; `chat_seq` is chat-order — different concerns |
| Client recovery hooks | Future | Phase 1's offline-drops are by design |

## Why these specific design choices

### Why centralize on `EventDispatcher`?

Future phases will add persistence, ACK tracking, and replay. Those
all hook into a single place — the dispatcher — without touching any
business service. The architectural rule:

- **Business services depend on `EventDispatcher` only.** They MUST
  NOT call Redis `INCR` directly, MUST NOT call `io.Emit(...)`
  directly.

This rule is what makes the system extensible without rewriting
business code each time.

### Why reuse the existing `"message"` channel instead of a new one?

The project's existing client code does `socket.on("message", ...)`
and routes by `data.event`. Introducing a separate channel (the
original Phase 1 spec proposed `"device:event"`) silently dropped
the new substrate's events for any client that hadn't added a new
listener — which is every client that exists today.

Reusing `"message"` with the legacy `{event, status, data}` outer
envelope means:

- The existing `socket.on("message", ...)` + `switch(data.event)`
  client code receives substrate events without any change.
- The substrate's full envelope (`device_seq`, `event_type`,
  `payload`, `metadata`, `created_at`) is inside `data` —
  additive fields that ignore-by-default for clients that haven't
  upgraded, and ready-to-consume for clients that have.
- Both legacy handlers and the new substrate share one wire
  contract; clients learn one routing pattern.

The substrate's value (per-device `device_seq`, per-device fanout,
batched Redis allocation, future persistence/replay hooks)
delivers on the server side regardless of channel name.

### Why per-device rooms (`device:{deviceID}`) instead of per-user rooms?

E2EE requires **per-device ciphertext**. Each device decrypts with
its own key material; the sender encrypts once per receiving device.
Per-user fanout would force one ciphertext per user — which all of
that user's devices would have to share, breaking the security
model.

### Why is the sequence batched via Redis pipeline?

Without it, allocating sequences for N receiver devices is N
sequential `INCR` round-trips. A pipeline packs all `INCR`s into one
round-trip; Redis processes them atomically server-side and returns
one batched reply.

For a typical multi-device fanout (≤6 devices), that's the
difference between `6 × Redis_RTT` and `1 × Redis_RTT`. Worth it on
the hot path.

### Why per-device payload **builders** instead of pre-built payloads?

Lazy evaluation. Today the dispatcher invokes every builder. In a
future phase, the dispatcher may skip builders for devices it knows
are offline (or outside the active fanout window), avoiding wasted
encryption work. Designing the API around builders preserves that
door.

### Why one Socket.IO channel for all event types?

Clients route by `data.event` on the existing `"message"` channel:

```js
socket.on('message', (msg) => {
  // msg = { event, status, data }
  // For substrate events, msg.data is the full envelope:
  //   { device_seq, event_type, payload, metadata, created_at }
  switch (msg.event) {
    case 'MESSAGE_NEW':  handleMessageNew(msg.data.payload, msg.data.device_seq); break;
    case 'CHAT_CLEARED': handleChatCleared(msg.data.payload, msg.data.device_seq); break;
    case 'DIRECT_MESSAGE_DELIVERED': /* legacy event */ break;
    // ...
  }
});
```

Adding a new event type server-side doesn't require client code to
register a new channel listener — only to add a new case in the
switch. The wire surface stays minimal.

## Components

### `internal/domain/deviceevent/`

- `EventType` enum (six initial values: `MESSAGE_NEW`, `MESSAGE_EDIT`,
  `MESSAGE_DELETE`, `CHAT_CREATED`, `CHAT_UPDATED`, `CHAT_DELETED`).
- `DeviceEvent` envelope.
- Six typed payload structs.
- `SocketEventName` constant (`"device:event"`).
- `DeviceRoom(deviceID)` and `DeviceSeqKey(deviceID)` single-source
  helpers.

### `internal/application/service/devicesequence/`

- `Service.GetNextSeq(ctx, deviceID) int64` — single `INCR`.
- `Service.GetNextSeqBatch(ctx, deviceIDs) map[string]int64` —
  pipelined `INCR`.
- `Service.GetCurrentSeq(ctx, deviceID) int64` — `GET` (returns 0 for
  unknown device).

### `internal/application/service/eventdispatcher/`

- `Service.DispatchToDevice(ctx, deviceID, eventType, payload, metadata)` —
  fire-and-forget single-device dispatch.
- `Service.DispatchToDevices(ctx, deviceIDs, eventType,
  payloadBuilders, metadata)` — fire-and-forget multi-device dispatch
  with batched sequence allocation + concurrent per-device emit.

### `internal/application/port/device_event_emitter.go` + `internal/infrastructure/socketio/device_event_emitter.go`

- `port.DeviceEventEmitter` — narrow port pinning channel
  `"device:event"`.
- Socket.IO implementation co-located with the existing `Emitter`.

### `internal/interfaces/socketio/identify/identify.go`

- The IDENTIFY handler joins the new `device:{deviceID}` room
  alongside the existing rooms (one additional `rooms.Join` call).

### `internal/application/service/devicemessage/` + `devicechat/`

- **Example** services showing per-device ciphertext fanout via the
  dispatcher. Not full business implementations.

## Verifying multi-device delivery locally

1. Start Redis + the gateway.
2. Open multiple WebSocket clients with **different** `deviceId` values
   (via your IDENTIFY flow).
3. From each client, observe that joining a chat / receiving a message
   only delivers events to that device's `device:{deviceID}` room.
4. Trigger a fanout (e.g., a message to multiple devices). Each client
   receives **one** `device:event` envelope containing its own
   `ciphertext` and its own monotonic `device_seq`.
5. To verify sequence monotonicity, expose
   `DeviceSequenceService.GetCurrentSeq` via a debug endpoint and
   inspect after each dispatch.

## Multi-node note

The Socket.IO Redis Adapter routes `io.To(room).Emit(...)` across all
nodes in the cluster automatically. The dispatcher doesn't need
node-aware logic — emit to the room, the adapter handles the rest.

## What you should NOT do

- Do NOT call `port.Cache.Incr` directly from business services —
  go through the dispatcher.
- Do NOT call `port.DeviceEventEmitter.EmitToRoom` directly from
  business services — go through the dispatcher.
- Do NOT add a `DispatchSamePayloadToAll(deviceIDs, payload)`
  convenience — that breaks per-device E2EE.
- Do NOT add persistence inside any business service in this phase.
  Persistence is Phase 2; it lands inside the dispatcher.

## What comes next

- **Phase 2:** persistence. The dispatcher writes envelopes to a
  per-device event store before/after emit. Business services don't
  change.
- **Phase 3:** ACK protocol. A `device:event:ack` channel server-bound
  carrying the latest applied `device_seq` per device. Enables
  garbage collection in the Phase 2 store.
- **Phase 4:** HELLO + replay on reconnect. Client sends its
  last-known `device_seq`; server replays from the Phase 2 store
  before resuming normal dispatch.
