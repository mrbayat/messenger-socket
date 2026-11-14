# ۱۸. رسید پیام گروهی (`delivered` / `read`)

تیک رسید وقتی همهٔ گیرندگان مورد انتظار پیام را تحویل گرفته یا خوانده‌اند.
شما این را **نمی‌فرستید**؛ از Kafka می‌آید و gateway به **همهٔ دستگاه‌های فرستنده** می‌فرستد (با persist برای replay آفلاین).

قبلی: [16-group-state-changed.md](./16-group-state-changed.md) · فهرست: [00-overview.md](./00-overview.md)

| | |
|---|---|
| منبع | Kafka topic `group-messaging` |
| action | همیشه `group.message.receipt_status` |
| تمایز delivered / read | فقط `data.status` (`1` یا `2`) |
| کلید Kafka | `senderUserId` |
| هدف سوکت | همهٔ دستگاه‌های `senderUserId` (DeviceEventStore + Correlate) |
| آفلاین | روی IDENTIFY replay می‌آید (`deviceEventSeq`) |

---

## قرارداد Kafka (ورودی gateway)

| `status` | معنی | Socket `event` |
|---|---|---|
| `1` | DELIVERED | `group:message:delivered` |
| `2` | READ | `group:message:read` |

`0` (SENT) هرگز publish نمی‌شود.

### مثال delivered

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

### مثال read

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

Delivery: **at-least-once**. کلاینت باید تیک را idempotent ببیند.

---

## گوش دادن (خروجی سوکت)

همان الگوی `user:sync:contacts`: realtime + replay یک شکل دارند و `deviceEventSeq` دارند.

```ts
socket.on("message", (envelope) => {
  switch (envelope.event) {
    case "group:message:delivered":
      break;
    case "group:message:read":
      break;
  }
});
```

### مثال delivered

```json
{
  "event": "group:message:delivered",
  "status": "success",
  "data": {
    "deviceEventSeq": 42,
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "messageId": "018f0000-0000-7000-8000-0000000000aa",
    "status": 1,
    "expectedRecipientCount": 2,
    "timestamp": "2026-11-14T10:15:30.123Z"
  }
}
```

### مثال read

```json
{
  "event": "group:message:read",
  "status": "success",
  "data": {
    "deviceEventSeq": 43,
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "messageId": "018f0000-0000-7000-8000-0000000000aa",
    "status": 2,
    "expectedRecipientCount": 2,
    "timestamp": "2026-11-14T10:16:01.456Z"
  }
}
```

`timestamp` همان RFC3339 کافکا است. `senderUserId` در payload سوکت نیست.

---

## مسیر gateway

`resolve sender devices → Correlate(AppendBatch) → EmitAssignedTargets`

مشابه `usersynccontacts`.
