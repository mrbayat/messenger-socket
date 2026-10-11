# Routing: carry the event name instead of re-parsing it per socket

## Problem

`LocalDispatcher.EmitLocal` labels the delivery span (`ws.send <event>`) and
the `ws.messages.sent` metric with the logical event name. The facade
marshalled the payload and dropped that name, so the destination node
recovered it with `json.Unmarshal` over the whole payload, once per target
socket. `json.Unmarshal` validates the full input, so the cost grows with
payload size and fan-out, and it bought nothing except a telemetry label.

## Change

The name is resolved once, where the payload is marshalled, and travels
with the message:

1. `Facade.marshalPayload` returns `(raw, name, err)`.
   - Payloads implementing `EventName() string` (`response.ResponsePayload[T]`)
     give the name with no decode.
   - `[]byte`, `json.RawMessage` and other structs (for example handler
     `ackEnvelope`s) are decoded once by `event.NameFromPayload`, per message.
2. `routing.OutboundMessage.Event`, copied by `DeliverMessage.Route` into
   `port.InboxEnvelope.Event`.
3. Pub/sub wire envelope key `"e"` (`omitempty`).
4. `DispatchInbound.Handle` passes `env.Event` to
   `LocalSocketDispatcher.EmitLocal(ctx, socketID, eventName, payload)`.
5. `LocalDispatcher`: a non-empty name is used directly. An empty one falls
   back to `wireEventName`, which keeps the old behaviour, including
   `event.MessageChannel` for malformed payloads or a missing or empty
   `event`.

The following are unchanged:
- Payload bytes and the Socket.IO channel (`message`).
- Routing, dedup, misses, ordering and handlers.
- Span and metric names for the same payload.

## Rolling deploy

| Sender | Receiver | Result |
|---|---|---|
| new | new | name carried, no decode |
| new | old | old decoder ignores `"e"`, parses per socket as before |
| old | new | `"e"` absent, so `Event` is empty and the per-socket fallback runs |
| old | old | unchanged |

When `Event` is empty, the new encoder produces byte-identical frames to
the old one (see the `pubsub/envelope_test.go` test
`TestEnvelope_EmptyEventEncodesLikeLegacy`).

## Benchmark

**Setup:**
- Package: `internal/infrastructure/routing/localdispatch`.
- Machine: Apple M1 Pro, Go 1.25.2, `-count=10`.
- Payload: a 4096-byte `ResponsePayload`-shaped JSON frame.
- Comparison: `benchstat` (p=0.000, n=10 for every row below).

**Benchmarks:**
- `EventName*` isolates the per-socket event-name step, with no socket I/O.
  - Before, it measured `wireEventName(payload)`.
  - After, it measures `deliveryEventName(name, payload)` with the carried
    name.
  - The `*Fallback` variants measure the same step with an empty name, as
    when a legacy sender is on the other end.
- `EmitLocalFanout` runs the real `EmitLocal` against N websocket clients
  connected to an in-process Socket.IO server. It includes the Socket.IO
  encode and the websocket write, which this change does not touch.

```
go test -run '^$' -bench . -benchmem -count=10 ./internal/infrastructure/routing/localdispatch/
benchstat routing-event-name-bench-before.txt routing-event-name-bench-after.txt
```

Raw samples are in `routing-event-name-bench-before.txt` and
`routing-event-name-bench-after.txt`. The baseline was taken on the
unmodified source.

### Isolated event-name cost (per message, to N sockets)

| Benchmark | Before ns/op | After ns/op | Δ | Before B/op | After B/op | Before allocs | After allocs |
|---|---|---|---|---|---|---|---|
| PerSocket | 22,674 | 1.2 | −99.99% | 272 | 0 | 7 | 0 |
| Fanout targets=1 | 22,565 | 1.6 | −99.99% | 272 | 0 | 7 | 0 |
| Fanout targets=10 | 229,150 | 12.0 | −99.99% | 2,720 | 0 | 70 | 0 |
| Fanout targets=100 | 2,252,832 | 120.2 | −99.99% | 27,200 | 0 | 700 | 0 |

### Real EmitLocal fan-out (includes socket I/O)

| Benchmark | Before | After | Δ time | Before B/op | After B/op | Δ B | Before allocs | After allocs | Δ allocs |
|---|---|---|---|---|---|---|---|---|---|
| targets=1 | 51.6 µs | 28.7 µs | −44.3% | 42.90 KiB | 42.63 KiB | −0.6% | 70 | 61.5 | −12.1% |
| targets=10 | 495.3 µs | 261.2 µs | −47.3% | 428.3 KiB | 425.4 KiB | −0.7% | 700 | 630 | −10.0% |
| targets=100 | 5.005 ms | 2.833 ms | −43.4% | 4.182 MiB | 4.154 MiB | −0.7% | 7,004 | 6,302 | −10.0% |

The reduction per socket (about 23 µs) matches the isolated decode cost, so
the remaining time is Socket.IO encode and websocket write.

### Fallback (empty name, after the change)

| Benchmark | ns/op | B/op | allocs/op |
|---|---|---|---|
| PerSocketFallback | 22,380 | 272 | 7 |
| FanoutFallback targets=100 | 2,451,000 | 27,200 | 700 |
| EmitLocalFanoutFallback targets=1 | 75,990 (±45%) | 43,920 | 68 |
| EmitLocalFanoutFallback targets=100 | 5,598,000 (±35%) | 4,182 KiB | 7,004 |

Memory and allocations in the fallback path equal the baseline. The
fallback socket-I/O timings were noisy (wide intervals), so read them as
"same order as baseline", not as a regression.

## Limitations

- The isolated benchmarks compare the per-socket step before and after.
  They are not the same function: before, the step decoded the payload;
  after, it returns the carried string.
- Payloads that are not `ResponsePayload` (raw bytes, handler
  `ackEnvelope`s) still cost one decode per message at the sender.
  - For `EmitLocal` (one socket) this is the same as before.
  - For routed fan-out it is one decode instead of one per destination
    socket.
- `Facade.Route` (caller-built `OutboundMessage`) leaves `Event` empty
  unless the caller sets it, so those messages take the destination
  fallback.
- During a rolling deploy, traffic between old and new nodes keeps the old
  per-socket cost until every node is upgraded.
- The benchmarks ran on a single developer machine; absolute numbers
  differ on production hardware.
