# ۱۸. رسید پیام گروهی (`delivered` / `read`)

دو نقش جدا با **همان نام ایونت** روی سیم:

| نقش | جهت | چه کسی می‌بیند | شکل `data` |
|---|---|---|---|
| **Ack گیرنده** | شما → سرور → `:ack` | فقط سوکت مبدأ | `{ groupId, items[] }` |
| **تیک نهایی فرستنده** | سرور → دستگاه‌های فرستنده | همهٔ دستگاه‌های sender (realtime + replay) | `{ deviceEventSeq, groupId, messageId, status, expectedRecipientCount, timestamp }` |

با `envelope.data` تشخیص دهید کدام است:

- اگر `items` هست → پاسخ ack گیرنده (`…:ack`)
- اگر `deviceEventSeq` + `status` عددی (`1`/`2`) هست → تیک fan-out برای فرستنده

قبلی: [16-group-state-changed.md](./16-group-state-changed.md) · فهرست: [00-overview.md](./00-overview.md)

---

## نمای کلی جریان

```text
گیرنده پیام را تحویل می‌گیرد
  → emit "group:message:delivered" { groupId, messageIds }
  → گوش به "group:message:delivered:ack" (فقط سوکت خودش)

گیرنده پیام را می‌خواند
  → emit "group:message:read" { groupId, messageIds }
  → گوش به "group:message:read:ack" (فقط سوکت خودش)

وقتی همهٔ گیرندگان مورد انتظار delivered/read شدند (GMS)
  → Kafka group.message.receipt_status
  → gateway به همهٔ دستگاه‌های فرستنده:
       "group:message:delivered" (status=1) یا "group:message:read" (status=2)
```

جزئیات هر عضو (چه کسی چه زمانی) با `group:message:info` است — این فایل فقط تیک کلی و ack دسته‌ای است.

---

# الف) شما → سرور — ack گیرنده

هویت از session است (`userId`). در payload نفرستید.
فقط برای **پیام‌های بدنه** که شما گیرندهٔ آن‌ها هستید.

| | delivered | read |
|---|---|---|
| emit | `group:message:delivered` | `group:message:read` |
| پاسخ موفقیت | `group:message:delivered:ack` | `group:message:read:ack` |
| fan-out به بقیه | ندارد | ندارد |
| سقف batch | `1..30` بعد از dedup | همان |

### ورودی مشترک

```ts
socket.emit("group:message:delivered", {
  groupId: "<UUIDv7>",
  messageIds: ["<TIMEUUID>", "..."], // 1..30، تکراری‌ها حذف می‌شوند
});

socket.emit("group:message:read", {
  groupId: "<UUIDv7>",
  messageIds: ["<TIMEUUID>", "..."],
});
```

| فیلد | اجباری | نکته |
|---|---|---|
| `groupId` | بله | UUIDv7 |
| `messageIds` | بله | TIMEUUID ردیف بدنه؛ خالی یا >30 → `BAD_REQUEST` |

### پاسخ موفقیت — delivered

```json
{
  "event": "group:message:delivered:ack",
  "status": "success",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "items": [
      {
        "messageId": "018f0000-0000-7000-8000-0000000000aa",
        "applied": true,
        "deliveredCount": 2,
        "expectedRecipientCount": 3,
        "error": ""
      }
    ]
  }
}
```

### پاسخ موفقیت — read

```json
{
  "event": "group:message:read:ack",
  "status": "success",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "items": [
      {
        "messageId": "018f0000-0000-7000-8000-0000000000aa",
        "applied": true,
        "deliveredCount": 3,
        "readCount": 2,
        "expectedRecipientCount": 3,
        "error": ""
      }
    ]
  }
}
```

| فیلد item | معنی |
|---|---|
| `messageId` | canonical؛ روی id خراب ممکن است خالی باشد |
| `applied` | `true` فقط اگر این بار تازه نوشته شد (اولین delivered/read شما برای آن id) |
| `deliveredCount` / `readCount` | شمارش مشتق بعد از این item؛ روی خطا `0` |
| `expectedRecipientCount` | تعداد گیرندهٔ مورد انتظار |
| `error` | خالی = ok برای آن id؛ غیرخالی = همان item شکست خورده |

`items` هرگز `null` نیست. ترتیب = first-seen بعد از dedup.

### خطا / miss

| وضعیت | رفتار کلاینت |
|---|---|
| `BAD_REQUEST` | payload را تکرار نکنید |
| `INTERNAL_SERVER_ERROR` | بعداً retry |
| آیتم با `error` غیرخالی | فقط همان id را دوباره در batch بعدی بگذارید |

این دو ایونت معمولاً `group:notfound` برنمی‌گردانند؛ نتیجهٔ per-id داخل `items` است.

### کی صدا بزنید

| ایونت | زمان پیشنهادی |
|---|---|
| `group:message:delivered` | بعد از دریافت و ذخیرهٔ امن پیام روی دستگاه (قبل از نمایش اجباری نیست) |
| `group:message:read` | وقتی کاربر پیام را واقعاً دیده (باز کردن چت / viewport) |

`applied: false` بدون `error` = قبلاً ack شده بود؛ UI را خراب نکنید (idempotent).

---

# ب) سرور → فرستنده — تیک نهایی (groupreceiptstatus)

شما این را **نمی‌فرستید**. وقتی همهٔ گیرندگان مورد انتظار delivered یا read شدند، از Kafka می‌آید و به **همهٔ دستگاه‌های فرستنده** می‌رسد (persist + replay آفلاین).

| | |
|---|---|
| منبع | Kafka topic `group-messaging` |
| action | همیشه `group.message.receipt_status` |
| تمایز delivered / read | `data.status` روی Kafka و همان `status` روی سوکت |
| کلید Kafka | `senderUserId` |
| هدف سوکت | همهٔ دستگاه‌های `senderUserId` |
| آفلاین | روی IDENTIFY / device-sync replay (`deviceEventSeq`) |

| `status` | معنی | Socket `event` |
|---|---|---|
| `1` | همه delivered | `group:message:delivered` |
| `2` | همه read | `group:message:read` |

`0` (SENT) publish نمی‌شود. Delivery: **at-least-once** → UI را idempotent روی `(groupId, messageId, status)` بسازید.

### قرارداد Kafka (مرجع؛ فرانت لازم نیست consume کند)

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

### گوش دادن روی سوکت

```ts
socket.on("message", (envelope) => {
  if (envelope.status !== "success") return;

  switch (envelope.event) {
    case "group:message:delivered":
      if (envelope.data?.deviceEventSeq != null) {
        // تیک نهایی برای فرستنده (همه گیرندگان delivered)
        applySenderReceiptTick(envelope.data);
      }
      break;
    case "group:message:read":
      if (envelope.data?.deviceEventSeq != null) {
        // تیک نهایی برای فرستنده (همه گیرندگان read)
        applySenderReceiptTick(envelope.data);
      }
      break;
    case "group:message:delivered:ack":
      // پاسخ batch خودتان به‌عنوان گیرنده
      break;
    case "group:message:read:ack":
      break;
  }
});
```

### مثال سوکت — delivered (فرستنده)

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

### مثال سوکت — read (فرستنده)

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

| فیلد | معنی |
|---|---|
| `deviceEventSeq` | برای gap-detect و replay؛ realtime و replay یک شکل‌اند |
| `groupId` / `messageId` | پیام شما |
| `status` | `1` delivered / `2` read |
| `expectedRecipientCount` | تعداد گیرندهٔ مورد انتظار در آن tick |
| `timestamp` | RFC3339 از Kafka |

`senderUserId` روی payload سوکت نیست (خودتان هستید).

---

## چک‌لیست پیاده‌سازی فرانت

1. روی دریافت پیام گروهی: `group:message:delivered` با `messageIds` بفرستید؛ `:ack` را handle کنید.
2. روی دیده شدن: `group:message:read` بفرستید؛ `:ack` را handle کنید.
3. اگر شما فرستنده هستید: روی `group:message:delivered` / `group:message:read` با `deviceEventSeq` تیک UI (مثلاً دو تیک) را به‌روز کنید.
4. هرگز payload تیک فرستنده را با پاسخ `:ack` گیرنده قاطی نکنید.
5. تیک فرستنده را روی `(groupId, messageId)` dedupe کنید (at-least-once).
