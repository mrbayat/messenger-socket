# Phase 25 — Consume GMS receipt ticks (`delivered` / `read`) from Kafka

## 0. What this phase is

`group-messaging-service` (GMS) publishes **message receipt ticks** when
an Ack crosses the group-wide threshold. The socket gateway must
**consume** that Kafka traffic and **process** it (fan-out to the
message sender’s live sessions).

This prompt locks the **wire contract** (topic, action, payload, when
each tick fires) and the gateway consume/process shape. Mirror
`internal/application/messaging/groupevent` + `port.TopicHandler`.

### Important shape (read before coding)

There are **not** two Kafka topics and **not** two `action` strings.

| Layer | Reality |
|---|---|
| GMS RPCs that can produce a tick | `AckGroupMessageDelivered`, `AckGroupMessageRead` |
| Kafka topic | **one**: `group-messaging` |
| Kafka `action` | **one**: `group.message.receipt_status` |
| Semantic “two events” | discriminated by `data.status` |

| `data.status` | Meaning | Typical source RPC |
|---|---|---|
| `1` | **DELIVERED** — every expected recipient has `delivered_at` | last Delivered ack that fills the threshold |
| `2` | **READ** — every expected recipient has `read_at` | last Read ack that fills the threshold (may skip Delivered if read lands in one step) |

`0` = SENT is **never** published.

Producer reference (GMS):

- Encode: `application/groupsend/shared/receipt_event.go`
- Constants: `ReceiptStatusDelivered=1`, `ReceiptStatusRead=2`
- Path: after durable receipt write → outbox `Save` (or direct publish if outbox off) → relay → topic

---

## 1. Kafka contract (locked)

### 1.1 Topic / key / ordering

| Item | Value |
|---|---|
| Topic | `group-messaging` |
| Kafka message key | UTF-8 **`senderUserId`** (canonical UUID string) |
| Value | JSON object below (raw bytes; no wrapper beyond this object) |
| Delivery | **at-least-once** (outbox relay may republish after crash) |

Partitioning follows `senderUserId` — per-sender order of ticks is the
goal, not global order across groups.

### 1.2 Envelope JSON (producer → gateway)

GMS does **not** use the full gateway `KafkaEnvelope` (`id` + `metadata`).
The body is:

```json
{
  "action": "group.message.receipt_status",
  "data": {
    "groupId": "<uuid>",
    "messageId": "<timeuuid canonical>",
    "senderUserId": "<uuid>",
    "status": 1,
    "expectedRecipientCount": 3
  },
  "timestamp": "2024-01-01T12:00:00.000Z"
}
```

| Field | Type | Notes |
|---|---|---|
| `action` | string | always `group.message.receipt_status` |
| `timestamp` | RFC3339 UTC | ack processing time on GMS |
| `data.groupId` | string UUID | group |
| `data.messageId` | string TIMEUUID | body message that reached the tick |
| `data.senderUserId` | string UUID | original sender; also Kafka key |
| `data.status` | number uint8 | **`1` = delivered tick, `2` = read tick** |
| `data.expectedRecipientCount` | int | roster size baked into receipt summary at send |

**Decode note:** `messaging.DecodeEnvelope[T]` still works if `id` /
`metadata` are absent (zero values). Prefer a dedicated decode into a
struct that only requires `action` / `data` / `timestamp` so the contract
stays explicit and does not depend on optional envelope fields.

Unknown `action` on this topic → log + **ack offset** (do not fail the
runner forever). Wrong `status` (not 1 or 2) → log + ack (poison).

### 1.3 The two semantic events (detail)

#### A) Delivered tick — `status: 1`

**When GMS emits**

1. Some recipient calls `AckGroupMessageDelivered` with `applied=true`.
2. After counting receipts, `ReceiptTickStatus` becomes **DELIVERED**
   (`delivered_count >= expectedRecipientCount > 0` and not yet READ).
3. One outbox/Kafka record is written for that message.

**Not emitted when**

- replay (`applied=false`)
- partial delivery (still SENT)
- `expectedRecipientCount == 0`
- tick already would be READ (then only status `2` is emitted)

**Example**

```json
{
  "action": "group.message.receipt_status",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "messageId": "018f0000-0000-7000-8000-0000000000aa",
    "senderUserId": "018f0000-0000-7000-8000-000000000099",
    "status": 1,
    "expectedRecipientCount": 2
  },
  "timestamp": "2026-11-14T10:15:30.123Z"
}
```

**Gateway meaning:** tell the **sender** that this group message is fully
delivered to the expected recipient set (double-check UI).

#### B) Read tick — `status: 2`

**When GMS emits**

1. Some recipient calls `AckGroupMessageRead` with `applied=true`
   (read implies delivered on that user row).
2. After counting, tick is **READ**
   (`read_count >= expectedRecipientCount > 0`).
3. One record with `status: 2`. If the same ack also crossed the
   delivered threshold in one shot, GMS emits **only READ** (not a
   separate delivered event for that transition).

**Example**

```json
{
  "action": "group.message.receipt_status",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "messageId": "018f0000-0000-7000-8000-0000000000aa",
    "senderUserId": "018f0000-0000-7000-8000-000000000099",
    "status": 2,
    "expectedRecipientCount": 2
  },
  "timestamp": "2026-11-14T10:16:01.456Z"
}
```

**Gateway meaning:** tell the **sender** that this group message is fully
read by the expected recipient set.

### 1.4 Duplicates

Two recipients crossing the threshold concurrently, or outbox retry,
may yield **duplicate** status records. Process must be **idempotent**
from the sender UI’s point of view (emitting the same socket nudge twice
is OK if clients treat it as “set tick to X”).

---

## 2. Closed decisions — gateway process

### 2.1 Consume

1. Add `messaging.TopicGroupMessaging = "group-messaging"`.
2. Add action constant
   `ActionGroupMessageReceiptStatus = "group.message.receipt_status"`.
3. New package
   `internal/application/messaging/groupreceiptstatus` (name flexible)
   implementing `port.TopicHandler`.
4. Register in `provideTopicHandlers` (Wire) so the shared consumer group
   subscribes to the topic automatically.

### 2.2 Process (fan-out)

For a valid decoded event with `status ∈ {1,2}`:

- Target: **live sessions of `data.senderUserId`** (same spirit as
  direct-chat delivered/seen confirm to the sender — use existing
  `RouteToUser` / personal-room helper already used elsewhere).
- Do **not** fan out to all group members.
- Do **not** call GMS back on this path.

**Outbound socket events (locked names):**

| Kafka `status` | Socket `event` |
|---|---|
| `1` | `group:message:delivered` |
| `2` | `group:message:read` |

**Outbound `data` (locked):**

```json
{
  "groupId": "<from kafka>",
  "messageId": "<from kafka>",
  "status": 1,
  "expectedRecipientCount": 2,
  "timestamp": "<kafka timestamp ms or RFC3339 — pick one and document in group-events doc>"
}
```

Omit `senderUserId` on the socket payload if the recipient is always the
sender themselves (optional; if included, must match session user).

Fan-out is **best-effort** after a successful decode: log route errors;
**return nil** from `Handle` so offsets advance (same policy as
`groupevent` for implemented actions). Decode failures return error.

### 2.3 Out of scope

- Consuming other payloads on `group-messaging` (none today except this
  action)
- Persisting ticks in DeviceEventStore / offline replay
- Push notification
- Changing GMS produce path
- Inbound socket ACK handlers (already exist separately)

---

## 3. Task list

### Task 1 — Domain constants + payload struct + decode tests (fixtures above)

### Task 2 — `TopicHandler`: branch on `status` 1 vs 2; ignore unknown action

### Task 3 — Fan-out service/port to sender sessions; wire DI

### Task 4 — Docs: new `docs/group-events/NN-group-message-receipt.md` with both examples

### Task 5 — Unit tests: decode, status branch, duplicate-safe emit, bad JSON

---

## 4. Acceptance checks

| # | Check | Expected |
|---|---|---|
| 1 | Handler `Topic()` is `group-messaging` | yes |
| 2 | Only `group.message.receipt_status` is processed | yes |
| 3 | `status=1` → socket `group:message:delivered` to sender | yes |
| 4 | `status=2` → socket `group:message:read` to sender | yes |
| 5 | Payload fields match §1.2 / outbound §2.2 | yes |
| 6 | Unknown action / bad status does not poison forever | yes |
| 7 | Docs include both JSON examples | yes |

---

## 5. Implementer note

Treat the two Ack RPCs as **producers of one Kafka action**. The gateway
discriminates **Delivered vs Read only via `data.status`**. Do not look
for topics named `AckGroupMessageDelivered` / `AckGroupMessageRead`.

Source of truth for produce semantics:
`group-messaging-service` ARCHITECTURE «رسید تحویل / رسید خواندن» and
`EncodeReceiptStatusEvent`.
