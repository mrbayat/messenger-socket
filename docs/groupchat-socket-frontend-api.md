# مستندات Socket.IO گروه (`groupchat`) — راهنمای Frontend

مرجع کامل پیاده‌سازی سمت کلاینت برای تمام ایونت‌های گروه در `new-apigateway-socket`.  
منبع حقیقت wire: `internal/domain/event/events.go` و `internal/domain/groupmessaging/wire.go`.

---

## ۱. مدل ارتباط (Wire Model)

| جهت | Socket.IO event name | محتوا |
|---|---|---|
| **Client → Server** | نام واقعی ایونت (مثلاً `group:send:message`) | آبجکت JSON ورودی همان ایونت |
| **Server → Client** | همیشه کانال ثابت `"message"` | envelope استاندارد زیر |

### Envelope خروجی (همه پاسخ‌ها و pushها)

```json
{
  "event": "group:send:message:ack",
  "status": "success",
  "data": { }
}
```

- `event`: نام منطقی ایونت (همان چیزی که کلاینت روی آن switch می‌کند).
- `status`: معمولاً `"success"`؛ برای خطاهای استاندارد `"error"`.
- `data`: payload تایپ‌شده؛ برای بعضی خطاها `{}` یا حذف می‌شود.

> کلاینت باید روی `socket.on("message", handler)` گوش دهد و بر اساس `payload.event` مسیریابی کند.

### هویت

- `userId` / `deviceId` / نقش از **session سوکت** می‌آید (handshake).
- در payload ورودی گروه، هویت کاربر/دستگاه **هرگز خوانده نمی‌شود**.
- شناسه‌های گروه: **UUIDv7**.
- شناسه‌های پیام (`messageId` / `targetMessageId` / `lastMessageId` / `clearedBefore`): **TIMEUUID** (UUID v1).

---

## ۲. خطاهای مشترک

| `event` | معنی برای Frontend | `data` |
|---|---|---|
| `BAD_REQUEST` | payload نامعتبر / فیلد اشتباه | معمولاً خالی |
| `ACCESS_DENIED` | عدم دسترسی (مثلاً حذف پیام دیگران، session مشکل‌دار) | معمولاً `{}` |
| `INTERNAL_SERVER_ERROR` | خطای زیرساختی | معمولاً خالی |
| `NOT_FOUND` | نام ایونت سوکت ناشناخته است | — |
| `group:notfound` | گروه وجود ندارد **یا** کاربر عضو فعال نیست | `{ "groupId" }` — `status` همچنان `success` |
| `group:message:notfound` | پیام هدف پیدا نشد / body نیست | `{ "groupId", "targetMessageIds": [...] }` — `status: success` |
| `group:fence:mismatch` | fence کلاینت قدیمی است | fence فعلی + (در send/edit) `clientMessageId` — `status: success` |

**نکته:** `group:notfound` را با `NOT_FOUND` اشتباه نگیرید.

---

## ۳. `messageType` در تایم‌لاین گروه

| مقدار | معنی | مسیر write |
|---:|---|---|
| `1` (یا `0`/omit روی send) | پیام بدنه (body) | `group:send:message` |
| `2` | کنترل حذف برای همه | فقط `group:delete:message` (روی send رد می‌شود) |
| `3` | کنترل ویرایش | فقط `group:edit:message` (روی send رد می‌شود) |
| `4` | پیام وضعیت / متادیتا (status) — **ciphertext رمزنگاری‌شده سمت کلاینت** | `group:send:message` با `messageType: 4` |

سرور ciphertext را decrypt نمی‌کند. برای `messageType = 4` بعد از decrypt باید JSON وضعیت را طبق بخش **۱۶** parse کنید.

---

## ۴. Fence مدل (برای send / edit / put-keys)

هر write وابسته به fence باید این فیلدها را بفرستد:

| فیلد | الزام |
|---|---|
| `epoch` | `>= 1` |
| `participantMobileRevision` | حداقل یکی از دو revision غیرخالی باشد |
| `participantWebRevision` | حداقل یکی از دو revision غیرخالی باشد |

مقادیر را از `group:fence:ack` یا `group:fence:mismatch` بگیرید و cache کنید.  
بعد از mismatch، fence محلی را **جایگزین** کنید و دوباره بفرستید.

> نام‌های قدیمی `participantHash` / `deviceHash` در wire فعلی استفاده نمی‌شوند.

---

## ۵. فهرست سریع ایونت‌ها

### ۵.۱ Client → Server

| ایونت | Ack / پاسخ اصلی |
|---|---|
| `group:chat:join` | بدون ack؛ ممکن است `group:members:online` |
| `group:chat:leave` | بدون ack |
| `group:fence` | `group:fence:ack` یا `group:notfound` |
| `group:devices:get` | `group:devices:get:ack` یا `group:notfound` |
| `group:send:message` | `group:send:message:ack` (+ live `group:receive:message`) |
| `group:edit:message` | `group:edit:message:ack` (+ live `group:receive:message`) |
| `group:delete:message` | `group:delete:message:ack` (+ live `group:receive:message`) |
| `group:delete:message:me` | `group:delete:message:me:ack` (همه دستگاه‌های خود کاربر) |
| `group:clear:chat` | `group:clear:chat:ack` (همه دستگاه‌های خود کاربر) |
| `group:keys:get` | `group:keys:get:ack` |
| `group:keys:put` | `group:keys:put:ack` |
| `group:message:delivered` | `group:message:delivered:ack` |
| `group:message:read` | `group:message:read:ack` |
| `group:message:info` | `group:message:info:ack` |
| `group:sync` | stream: `started` / `sender-keys` / `batch` / `done` یا `error` |

### ۵.۲ Server → Client (push)

| ایونت | منبع |
|---|---|
| `group:list:ack` | بعد از `IDENTIFY` (با `groupVersion?`) — version-gated |
| `group:receive:message` | ارسال / ویرایش / حذف موفق |
| `group:members:online` | بعد از join (اگر onlineCount > 0) |
| `group:presence:update` | تغییر ONLINE/OFFLINE عضو |
| `group:state:changed` | Kafka مدیریت گروه |
| `group:message:delivered:sync` | تیک delivered زنده برای فرستنده (بدون DES؛ offline با pull) |
| `group:message:read:sync` | تیک read زنده برای فرستنده (بدون DES؛ offline با pull) |
| `group:fence:mismatch` | رد fence روی write |
| `group:notfound` / `group:message:notfound` | missهای امن/شمارشی |

---

## ۶. Join / Leave / Presence

### ۶.۱ `group:chat:join` (inbound)

باز کردن UI گروه (معادل `CHAT_JOIN`).

**Request**

```json
{
  "groupId": "018f0000-0000-7000-8000-000000000001"
}
```

**رفتار فعلی سرور**

- اعتبارسنجی `groupId` (UUIDv7)؛ نامعتبر → `BAD_REQUEST`.
- اگر عضو نباشد / گروه miss باشد: **silent stop** (بدون emit).
- اگر last-seen کاربر باز باشد: subscribe presence گروه + در صورت `onlineCount > 0` ایونت زیر.
- **فعلاً `group:chat:join:ack` emit نمی‌شود.**

**Outbound ممکن: `group:members:online`**

```json
{
  "event": "group:members:online",
  "status": "success",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "onlineCount": 3
  }
}
```

- `onlineCount` تعداد **سایر** اعضا (بدون خود کاربر).
- اگر صفر باشد emit نمی‌شود.

### ۶.۲ `group:chat:leave` (inbound)

```json
{
  "groupId": "018f0000-0000-7000-8000-000000000001"
}
```

- بدون ack.
- unsubscribe presence (best-effort).

### ۶.۳ `group:presence:update` (server push)

```json
{
  "event": "group:presence:update",
  "status": "success",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "status": "ONLINE"
  }
}
```

- `status`: `"ONLINE"` | `"OFFLINE"`.
- کلاینت: `ONLINE` → `onlineCount + 1` ، `OFFLINE` → `onlineCount - 1` (کف صفر).
- فقط برای کسانی که از طریق join روی گروه subscribe شده‌اند.

---

## ۷. Fence و Devices

### ۷.۱ `group:fence` → `group:fence:ack`

**Request**

```json
{
  "groupId": "018f0000-0000-7000-8000-000000000001"
}
```

**Ack**

```json
{
  "event": "group:fence:ack",
  "status": "success",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "epoch": 3,
    "participantMobileRevision": "a1b2c3...",
    "participantWebRevision": "d4e5f6...",
    "userIds": [
      "018f0000-0000-7000-8000-000000000010",
      "018f0000-0000-7000-8000-000000000011"
    ]
  }
}
```

- `userIds` هیچ‌وقت `null` نیست (حداقل `[]`).
- miss → `group:notfound`.

### ۷.۲ `group:devices:get` → `group:devices:get:ack`

لیست دستگاه‌های ثبت‌شده در گروه (برای ساخت distribution/SKDM).

**Request**

```json
{
  "groupId": "018f0000-0000-7000-8000-000000000001"
}
```

**Ack**

```json
{
  "event": "group:devices:get:ack",
  "status": "success",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "devices": [
      { "userId": "018f0000-0000-7000-8000-000000000010", "deviceId": "018f0000-0000-7000-8000-000000000110" }
    ],
    "participantWebRevision": "d4e5f6..."
  }
}
```

- `devices` هیچ‌وقت `null` نیست.
- miss → `group:notfound`.

### ۷.۳ `group:list:ack` (پس از `IDENTIFY`)

ایونت inbound `group:list` حذف شده است. لیست گروه‌ها بعد از `IDENTIFY` به‌صورت async با `group:list:ack` می‌آید.

روی `IDENTIFY` فیلد اختیاری `groupVersion` (TIMEUUID) را بفرستید:

- خالی/omit → همیشه لیست کامل
- برابر با نسخهٔ سرور → `groups: null` (کش معتبر)
- نابرابر → لیست تازه + `version` سرور
- نامعتبر → `BAD_REQUEST` + disconnect

**Push** (لیست تازه)

```json
{
  "event": "group:list:ack",
  "status": "success",
  "data": {
    "version": "c232ab00-9414-11ec-b3c8-9f6bdeced846",
    "groups": [
      {
        "groupId": "018f0000-0000-7000-8000-000000000001",
        "isActive": true
      },
      {
        "groupId": "018f0000-0000-7000-8000-000000000002",
        "isActive": false
      }
    ]
  }
}
```

**Push** (نسخه بدون تغییر)

```json
{
  "event": "group:list:ack",
  "status": "success",
  "data": {
    "version": "c232ab00-9414-11ec-b3c8-9f6bdeced846",
    "groups": null
  }
}
```

- `version` همیشه نسخهٔ سرور است (TimeUUID یا `"-"` وقتی ردیف Cassandra نیست).
- `groups: null` یعنی کش کلاینت معتبر است؛ آرایهٔ خالی یعنی کاربر گروهی ندارد.
- `isActive: false` یعنی کاربر از گروه خارج / remove شده ولی ردیف هنوز هست.

---

## ۸. ارسال / دریافت پیام

### ۸.۱ `group:send:message`

**Request**

```json
{
  "groupId": "018f0000-0000-7000-8000-000000000001",
  "clientMessageId": "local-uuid-or-string-1-128",
  "epoch": 3,
  "participantMobileRevision": "a1b2c3...",
  "participantWebRevision": "d4e5f6...",
  "ciphertext": "<standard-base64>",
  "messageType": 1,
  "distributions": [
    {
      "recipientUserId": "018f0000-0000-7000-8000-000000000020",
      "recipientDeviceId": "018f0000-0000-7000-8000-000000000120",
      "skdm": "<standard-base64>"
    }
  ]
}
```

قوانین:

- `clientMessageId`: طول ۱..۱۲۸ (idempotency).
- `ciphertext`: base64 استاندارد، غیرخالی.
- `messageType`: `1` یا `4` (مقدار `0`/omit → body). `2` و `3` رد می‌شوند (`BAD_REQUEST`).
- `distributions`: اختیاری، حداکثر ۶۴ ردیف SKDM.
- حداقل یکی از `participantMobileRevision` / `participantWebRevision` لازم است.

**Ack (`group:send:message:ack`)** — فقط سوکت مبدأ

```json
{
  "event": "group:send:message:ack",
  "status": "success",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "messageId": "timeuuid-of-row",
    "clientMessageId": "local-uuid-or-string-1-128",
    "sentAtMs": 1732867200123,
    "epoch": 3,
    "userIds": [
      "018f0000-0000-7000-8000-000000000010",
      "018f0000-0000-7000-8000-000000000011"
    ]
  }
}
```

- `userIds`: roster پذیرفته‌شده برای fan-out. روی replay ایدمپوتنت ممکن است `[]` باشد → **live receive نزنید/منتظر نباشید**.
- optimistic UI را با `clientMessageId` به `messageId` سرور correlate کنید.

**Live delivery: `group:receive:message`**

```json
{
  "event": "group:receive:message",
  "status": "success",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "messageId": "timeuuid-of-row",
    "sentAtMs": 1732867200123,
    "messageType": 1,
    "senderUserId": "018f0000-0000-7000-8000-000000000010",
    "senderDeviceId": "018f0000-0000-7000-8000-000000000110",
    "epoch": 3,
    "ciphertext": "<standard-base64>",
    "targetMessageId": ""
  }
}
```

- به همه sessionهای زنده اعضای `userIds` (شامل فرستنده) می‌رود.
- کلاینت روی `messageId` dedupe کند (سوکت فرستنده هم ack و هم receive می‌گیرد).
- برای body/status: `targetMessageId` خالی است.
- برای status (`messageType: 4`): بعد از decrypt → بخش ۱۶.
- offline replay از این مسیر نیست؛ با `group:sync` تاریخچه بگیرید.

**Fence mismatch**

```json
{
  "event": "group:fence:mismatch",
  "status": "success",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "clientMessageId": "local-uuid-or-string-1-128",
    "epoch": 4,
    "participantMobileRevision": "...",
    "participantWebRevision": "...",
    "userIds": []
  }
}
```

- اگر گروه gone باشد ممکن است `userIds` خالی باشد؛ این را با `group:notfound` یکی ندانید.

### ۸.۲ `group:edit:message`

مثل send + `targetMessageId` (TIMEUUID پیام body اصلی).

**Request (خلاصه)**

```json
{
  "groupId": "...",
  "targetMessageId": "timeuuid-original-body",
  "clientMessageId": "...",
  "epoch": 3,
  "participantMobileRevision": "...",
  "participantWebRevision": "...",
  "ciphertext": "<base64>",
  "distributions": []
}
```

**Ack (`group:edit:message:ack`)**

```json
{
  "event": "group:edit:message:ack",
  "status": "success",
  "data": {
    "groupId": "...",
    "messageId": "timeuuid-edit-row",
    "clientMessageId": "...",
    "sentAtMs": 1732867300000,
    "epoch": 3,
    "targetMessageId": "timeuuid-original-body",
    "userIds": ["..."]
  }
}
```

**Receive:** همان `group:receive:message` با `messageType: 3` و `targetMessageId` پر.

خطاها:

- fence → `group:fence:mismatch`
- پیام اصلی نیست → `group:message:notfound` با `targetMessageIds: [id]`
- مالک نیست → `ACCESS_DENIED`
- گروه miss → `group:notfound`

### ۸.۳ `group:delete:message` (حذف برای همه)

**Request**

```json
{
  "groupId": "...",
  "targetMessageIds": ["timeuuid-1", "timeuuid-2"]
}
```

- ۱..۳۰ شناسه یکتا (اولین رخداد نگه داشته می‌شود).
- بدون fence.
- اگر هر پیام متعلق به فرستنده نباشد → کل batch `ACCESS_DENIED`.
- اگر هر هدف miss باشد → `group:message:notfound` (بدون fan-out).

**Ack فقط وقتی همه موفق باشند**

```json
{
  "event": "group:delete:message:ack",
  "status": "success",
  "data": {
    "groupId": "...",
    "targetMessageIds": ["timeuuid-1", "timeuuid-2"],
    "userIds": ["..."]
  }
}
```

**Receive:** یک فریم `group:receive:message` به‌ازای هر آیتم موفق با:

- `messageType: 2`
- `ciphertext: ""`
- `targetMessageId` = پیام حذف‌شده

### ۸.۴ `group:delete:message:me` (حذف برای من)

**Request**

```json
{
  "groupId": "...",
  "targetMessageIds": ["timeuuid-1"]
}
```

- ۱..۱۵ شناسه.
- بدون fence / بدون owner check.
- اعضای دیگر مطلع نمی‌شوند.

**Ack به همه دستگاه‌های همان کاربر (`group:delete:message:me:ack`)**

```json
{
  "event": "group:delete:message:me:ack",
  "status": "success",
  "data": {
    "groupId": "...",
    "targetMessageIds": ["timeuuid-1"],
    "deviceId": "device-that-submitted"
  }
}
```

- دستگاه مبدأ می‌تواند با `deviceId` درخواست خودش را بشناسد.

### ۸.۵ `group:clear:chat` (پاک کردن چت برای من)

**Request**

```json
{
  "groupId": "..."
}
```

**Ack به همه دستگاه‌های کاربر (`group:clear:chat:ack`)**

```json
{
  "event": "group:clear:chat:ack",
  "status": "success",
  "data": {
    "groupId": "...",
    "clearedBefore": "timeuuid-watermark",
    "clearedAtMs": 1732867400000,
    "deviceId": "device-that-submitted"
  }
}
```

- UI محلی: پیام‌های قبل از watermark را برای این کاربر مخفی/پاک کند.
- اعضای دیگر مطلع نمی‌شوند.

---

## ۹. Sender Keys

### ۹.۱ `group:keys:get` → `group:keys:get:ack`

**Request**

```json
{
  "queries": [
    {
      "groupId": "...",
      "senderDeviceId": "...",
      "epoch": 3
    }
  ]
}
```

- `queries` طول ۱..۶۴.
- فقط hitها برمی‌گردند (miss حذف می‌شود، خطا نیست).

**Ack**

```json
{
  "event": "group:keys:get:ack",
  "status": "success",
  "data": {
    "keys": [
      {
        "groupId": "...",
        "senderDeviceId": "...",
        "epoch": 3,
        "senderUserId": "...",
        "skdm": "<base64>"
      }
    ]
  }
}
```

- `keys` هیچ‌وقت `null` نیست.

### ۹.۲ `group:keys:put` → `group:keys:put:ack`

Upsert SKDM بدون پیام چت. Fence-gated مثل send. **بدون live push به گیرندگان** (گیرنده با `group:keys:get` / sync می‌گیرد).

**Request**

```json
{
  "groupId": "...",
  "epoch": 3,
  "participantMobileRevision": "...",
  "participantWebRevision": "...",
  "distributions": [
    {
      "recipientUserId": "...",
      "recipientDeviceId": "...",
      "skdm": "<base64>"
    }
  ]
}
```

- `distributions` الزامی، ۱..۶۴.

**Ack**

```json
{
  "event": "group:keys:put:ack",
  "status": "success",
  "data": {
    "groupId": "...",
    "epoch": 3,
    "written": 2
  }
}
```

- fence reject → `group:fence:mismatch` **بدون** `clientMessageId`.

---

## ۱۰. Receipts (delivered / read / info)

### ۱۰.۱ `group:message:delivered` → `:ack`

گیرنده بعد از دریافت body، batch ack می‌زند.

**Request**

```json
{
  "groupId": "...",
  "messageIds": ["timeuuid-1", "timeuuid-2"]
}
```

- ۱..۱۵ TIMEUUID یکتا.

**Ack**

```json
{
  "event": "group:message:delivered:ack",
  "status": "success",
  "data": {
    "groupId": "...",
    "items": [
      {
        "messageId": "timeuuid-1",
        "applied": true,
        "deliveredCount": 2,
        "expectedRecipientCount": 4,
        "error": ""
      }
    ]
  }
}
```

### ۱۰.۲ `group:message:read` → `:ack`

مشابه delivered با فیلد اضافه `readCount`.

**Ack item**

```json
{
  "messageId": "timeuuid-1",
  "applied": true,
  "deliveredCount": 2,
  "readCount": 1,
  "expectedRecipientCount": 4,
  "error": ""
}
```

### ۱۰.۳ `group:message:info` → `:ack` (فقط فرستنده)

**Request**

```json
{
  "groupId": "...",
  "messageId": "timeuuid-1"
}
```

**Ack**

```json
{
  "event": "group:message:info:ack",
  "status": "success",
  "data": {
    "groupId": "...",
    "messageId": "timeuuid-1",
    "receipts": [
      {
        "userId": "...",
        "deliveredAtMs": 1732867500000,
        "readAtMs": 0
      }
    ]
  }
}
```

- `readAtMs = 0` یعنی delivered شده ولی هنوز read نشده.
- `receipts` هیچ‌وقت `null` نیست.

### ۱۰.۴ Sync تیک برای فرستنده (live + pull)

وقتی وضعیت کلی پیام به delivered/read برسد، Gateway روی `group.events` تیک زنده را فقط به **sessionهای آنلاین فرستنده** می‌فرستد (`RouteToUser`). **بدون DeviceEventStore** و **بدون `deviceEventSeq`** روی payload زنده — gap را دیگر از DES نگیر.

کلاینت باید هر تیک را با `max(local, remote)` روی status همان `messageId` اعمال کند (Kafka ممکن است duplicate بدهد).

**`group:message:delivered:sync`**

```json
{
  "event": "group:message:delivered:sync",
  "status": "success",
  "data": {
    "groupId": "...",
    "messageId": "...",
    "status": 1,
    "expectedRecipientCount": 4,
    "timestamp": "2026-11-14T10:15:30.123Z"
  }
}
```

**`group:message:read:sync`** — همان شکل با `event: "group:message:read:sync"` و معمولاً `"status": 2`.

معنی `status` عددی:

| مقدار | معنی |
|---:|---|
| `0` | sent |
| `1` | delivered |
| `2` | read |

جزئیات per-recipient همچنان با `group:message:info`.

### ۱۰.۵ Offline pull — `group:receipts:sync`

منبع دوام برای تیک‌های از‌دست‌رفته بعد از قطع: unary به GMS `SyncSenderReceiptStatuses`. اولین بار `updatedAfterMs: 0`؛ بعد cursorهای `nextCursors` را نگه دار. Merge با live و local همیشه `max`.

**Inbound `group:receipts:sync`**

```json
{
  "groups": [{ "groupId": "...", "updatedAfterMs": 0 }]
}
```

Page size سمت سرور است (`group.sync_receipt_page_size` در GMS)؛ کلاینت `limit` نمی‌فرستد.

**Ack `group:receipts:sync:ack`**

```json
{
  "event": "group:receipts:sync:ack",
  "status": "success",
  "data": {
    "items": [{
      "groupId": "...",
      "messageId": "...",
      "status": 1,
      "expectedRecipientCount": 4,
      "updatedAtMs": 123
    }],
    "nextCursors": [{ "groupId": "...", "updatedAfterMs": 123 }],
    "hasMore": false
  }
}
```

- هویت از session است؛ `userId` را از body نفرست.
- سقف تعداد گروه با GMS هم‌تراز است (پیش‌فرض ۲۰).
- این مسیر را با `group:sync` / SyncGroups قاطی نکن.

---

## ۱۱. `group:sync` (بازیابی تاریخچه)

### ۱۱.۱ Inbound

```json
{
  "requestId": "018f0000-0000-7000-8000-000000000099",
  "groups": [
    {
      "groupId": "...",
      "lastMessageId": "",
      "historyVersion": 0,
      "epoch": 0
    }
  ]
}
```

- `requestId`: UUIDv7 (برای correlate کردن فریم‌های stream).
- `groups`: ۱..N (N از کانفیگ، پیش‌فرض ۵)، dedupe با first-seen.
- `lastMessageId` خالی = از ابتدا / طبق منطق GMS.
- `historyVersion` و `epoch` برای تشخیص نیاز به resync.

### ۱۱.۲ فریم‌های خروجی (ترتیب مفهومی per-group)

**`group:sync:started`**

```json
{
  "event": "group:sync:started",
  "status": "success",
  "data": {
    "requestId": "...",
    "groupId": "...",
    "historyVersion": 5,
    "resyncRequired": false,
    "startCursor": "..."
  }
}
```

**`group:sync:sender-keys`**

```json
{
  "event": "group:sync:sender-keys",
  "status": "success",
  "data": {
    "requestId": "...",
    "groupId": "...",
    "keys": [
      {
        "groupId": "...",
        "senderDeviceId": "...",
        "epoch": 3,
        "senderUserId": "...",
        "skdm": "<base64>"
      }
    ]
  }
}
```

**`group:sync:batch`**

```json
{
  "event": "group:sync:batch",
  "status": "success",
  "data": {
    "requestId": "...",
    "groupId": "...",
    "items": [
      {
        "messageId": "...",
        "sentAtMs": 1732867200123,
        "messageType": 1,
        "senderUserId": "...",
        "senderDeviceId": "...",
        "epoch": 3,
        "ciphertext": "<base64>",
        "targetMessageId": ""
      }
    ],
    "nextCursor": "..."
  }
}
```

- `items` هیچ‌وقت `null` نیست.
- `messageType` می‌تواند ۱/۲/۳/۴ باشد؛ برای ۴ بعد از decrypt بخش ۱۶ را اعمال کنید.

**`group:sync:done`**

```json
{
  "event": "group:sync:done",
  "status": "success",
  "data": {
    "requestId": "...",
    "groups": [
      {
        "groupId": "...",
        "status": "OK",
        "hasMore": false,
        "nextCursor": "",
        "resyncRequired": false,
        "historyVersion": 5
      }
    ]
  }
}
```

مقادیر رایج `groups[].status`:

| status | معنی |
|---|---|
| `OK` | موفق |
| `GROUP_NOT_FOUND` | گروه/عضویت miss |
| `INTERNAL_ERROR` | خطای داخلی برای آن گروه |

اگر `hasMore=true`، با `lastMessageId/nextCursor` و `historyVersion` به‌روز دوباره sync بزنید.

**`group:sync:error`** (سطح کل request)

```json
{
  "event": "group:sync:error",
  "status": "success",
  "data": {
    "requestId": "...",
    "code": "TOO_MANY_CONCURRENT_SYNCS"
  }
}
```

کدها:

- `TOO_MANY_CONCURRENT_SYNCS`
- `TIMEOUT`
- `BAD_REQUEST`
- `INTERNAL_ERROR`

> با disconnect کلاینت معمولاً `done`/`error` suppress می‌شود.

---

## ۱۲. `group:state:changed` (مدیریت گروه از Kafka)

یک listener برای همه actionها:

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "<discriminator>",
    "data": { }
  }
}
```

### ۱۲.۱ اکشن‌هایی که gateway امروز از Kafka emit می‌کند

#### `group.created`

به همه `memberIds` (شامل owner):

```json
{
  "action": "group.created",
  "data": {
    "description": "Group for project discussions",
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "maxMembers": 500,
    "memberIds": ["...", "..."],
    "membersCount": 2,
    "name": "Project Team",
    "ownerId": "...",
    "version": 1
  }
}
```

> متادیتای نمایشی نام/توضیح در مسیر E2E ممکن است جداگانه با status message هم بیاید (بخش ۱۶). این فریم سیگنال سروری «گروه ساخته شد / عضو شو» است.

#### `group.you_were_added` (به کاربرانی که تازه اضافه شدند)

```json
{
  "action": "group.you_were_added",
  "data": {
    "groupId": "...",
    "systemMessageId": "...",
    "version": 2
  }
}
```

#### `group.member_added` (به اعضای باقی‌مانده)

```json
{
  "action": "group.member_added",
  "data": {
    "groupId": "...",
    "systemMessageId": "...",
    "userIds": ["...", "..."],
    "version": 2
  }
}
```

#### `group.you_were_removed`

```json
{
  "action": "group.you_were_removed",
  "data": {
    "groupId": "...",
    "systemMessageId": "..."
  }
}
```

#### `group.member_removed` (به باقی‌مانده‌ها)

```json
{
  "action": "group.member_removed",
  "data": {
    "groupId": "...",
    "systemMessageId": "...",
    "userId": "...",
    "version": 3
  }
}
```

#### `group.you_left`

```json
{
  "action": "group.you_left",
  "data": {
    "groupId": "...",
    "systemMessageId": "..."
  }
}
```

#### `group.member_left` (به باقی‌مانده‌ها)

```json
{
  "action": "group.member_left",
  "data": {
    "groupId": "...",
    "systemMessageId": "...",
    "userId": "...",
    "version": 4
  }
}
```

#### `group.ownership_transferred` (به همهٔ اعضای فعال)

```json
{
  "action": "group.ownership_transferred",
  "data": {
    "groupId": "...",
    "previousOwnerId": "...",
    "newOwnerId": "...",
    "newOwnerPreviousRole": 3,
    "systemMessageId": "..."
  }
}
```

#### `group.member_role_changed` (به همهٔ اعضای فعال)

```json
{
  "action": "group.member_role_changed",
  "data": {
    "groupId": "...",
    "userId": "...",
    "fromRole": 3,
    "toRole": 2,
    "systemMessageId": "..."
  }
}
```

#### `group.deleted`

```json
{
  "action": "group.deleted",
  "data": {
    "deletedBy": "...",
    "groupId": "...",
    "systemMessageId": "...",
    "version": 5
  }
}
```

### ۱۲.۲ نکته مهم برای Frontend

اکشن‌های متادیتای رمزشده (نام، توضیح، آواتار، settings، role) عمدتاً از مسیر پیام `messageType = 4` می‌آیند.  
`group.ownership_transferred` علاوه بر status E2E، از Kafka هم به صورت `group:state:changed` برای همهٔ اعضای فعال می‌آید.  
همزمان برای add/remove/left/ownership هم فریم state-changed سروری دارید و هم ممکن است status E2E بیاید — UI را طوری طراحی کنید که هر دو منبع را پوشش دهد و روی `groupId`/action idempotent باشد.

---

## ۱۳. جریان پیشنهادی کلاینت (Messaging)

1. بعد از ورود: `IDENTIFY` با `groupVersion?` → بک‌گراند `group:list:ack`.
2. باز کردن یک گروه: `group:chat:join` + `group:fence` + در صورت نیاز `group:devices:get` / `group:keys:get`.
3. تاریخچه: `group:sync` تا `group:sync:done` با `hasMore=false` و `status=OK`.
4. ارسال body: encrypt → `group:send:message` با `messageType:1` (+ distributions در صورت نیاز SKDM).
5. روی ack: optimistic را با `messageId` نهایی کنید؛ روی receive dedupe کنید.
6. روی `group:fence:mismatch`: fence را عوض کنید، کلید/distribution را در صورت نیاز بازسازی کنید، retry.
7. delivered/read: بعد از decrypt موفق body، `group:message:delivered` / `group:message:read`.
8. فرستنده برای تیک‌ها به `*:sync` گوش دهد (و replay دستگاه).

---

## ۱۴. جریان پیشنهادی برای Status / متادیتا (`messageType: 4`)

1. JSON وضعیت را طبق بخش ۱۶ بسازید.
2. با Sender Key گروه encrypt کنید → `ciphertext` base64.
3. با fence فعلی `group:send:message` بفرستید: `"messageType": 4`.
4. اعضای آنلاین همان فریم را در `group:receive:message` با `messageType: 4` می‌گیرند.
5. بعد از decrypt، روی `action` switch کنید و state محلی گروه را آپدیت کنید.
6. اعضای offline از `group:sync` همان ردیف status را می‌گیرند.

سرور محتوا را نمی‌بیند؛ قرارداد decrypt کاملاً بین‌کلاینتی است و باید بین پلتفرم‌ها یکسان بماند.

---

## ۱۵. Checklist پیاده‌سازی Frontend

- [ ] یک listener روی کانال `"message"`
- [ ] handler برای همه ایونت‌های بخش ۵
- [ ] cache fence: `epoch` + هر دو revision + `userIds`
- [ ] retry روی `group:fence:mismatch`
- [ ] dedupe `group:receive:message` با `messageId`
- [ ] پشتیبانی `messageType` 1/2/3/4 در receive و sync batch
- [ ] parser کامل decrypt وضعیت (بخش ۱۶)
- [ ] handlerهای `group:state:changed` (created / you_* / member_* / deleted)
- [ ] sync stream state machine با `requestId`
- [ ] hide/clear فقط سمت کاربر فعلی (چنددستگاهی با `deviceId`)
- [ ] receipt live (`*:sync`) بدون اتکا به `deviceEventSeq`
- [ ] offline pull `group:receipts:sync` با `updatedAfterMs=0` سپس `max` merge

---

## ۱۶. قرارداد Decrypt برای `messageType = 4` (Status / Metadata)

پس از decrypt موفق `ciphertext`، JSON زیر را انتظار داشته باشید:

```json
{
  "action": "<string>",
  "data": { }
}
```

### ۱) ساخت گروه — `group.created`

```json
{
  "action": "group.created",
  "data": {
    "name": "Project Team",
    "description": "Group for project discussions",
    "settings": {
      "editGroupSettings": false,
      "sendNewMessages": true,
      "addOtherMembers": false,
      "inviteViaLink": false,
      "joinPolicy": "INVITE_ONLY"
    }
  }
}
```

### ۲) تغییر نام — `group.name_changed`

```json
{
  "action": "group.name_changed",
  "data": {
    "name": "New Group Name"
  }
}
```

### ۳) تغییر توضیحات — `group.description_changed`

```json
{
  "action": "group.description_changed",
  "data": {
    "description": "Updated group description"
  }
}
```

### ۴) تغییر تصویر — `group.avatar_changed`

```json
{
  "action": "group.avatar_changed",
  "data": {
    "avatarUrl": "https://cdn.example.com/groups/avatar.jpg"
  }
}
```

### ۵) تغییر تنظیمات — `group.settings_updated`

```json
{
  "action": "group.settings_updated",
  "data": {
    "settings": {
      "editGroupSettings": true,
      "sendNewMessages": true,
      "addOtherMembers": true,
      "inviteViaLink": true,
      "joinPolicy": "ANYONE"
    }
  }
}
```

`joinPolicy`های قرارداد کلاینت: `"INVITE_ONLY"` | `"ANYONE"`.

### ۶) افزودن عضو — `group.member_added`

```json
{
  "action": "group.member_added",
  "data": {
    "systemMessageId": "018f0000-0000-7000-8000-000000000099",
    "userIds": [
      "018f0000-0000-7000-8000-000000000020",
      "018f0000-0000-7000-8000-000000000021"
    ]
  }
}
```

### ۷) حذف عضو — `group.member_removed`

```json
{
  "action": "group.member_removed",
  "data": {
    "systemMessageId": "018f0000-0000-7000-8000-000000000098",
    "userId": "018f0000-0000-7000-8000-000000000020"
  }
}
```

### ۸) خروج عضو — `group.member_left`

```json
{
  "action": "group.member_left",
  "data": {
    "systemMessageId": "018f0000-0000-7000-8000-000000000097",
    "userId": "018f0000-0000-7000-8000-000000000020"
  }
}
```

### ۹) تغییر نقش — `group.member_role_changed`

```json
{
  "action": "group.member_role_changed",
  "data": {
    "userId": "018f0000-0000-7000-8000-000000000020",
    "fromRole": 3,
    "toRole": 2,
    "systemMessageId": "018f0000-0000-7000-8000-000000000095"
  }
}
```

نقش‌های عددی همان enum عضویت هستند (`1=OWNER`, `2=ADMIN`, `3=MEMBER`).

### ۱۰) انتقال مالکیت — `group.ownership_transferred`

```json
{
  "action": "group.ownership_transferred",
  "data": {
    "previousOwnerId": "018f0000-0000-7000-8000-000000000010",
    "newOwnerId": "018f0000-0000-7000-8000-000000000020",
    "newOwnerPreviousRole": 3,
    "systemMessageId": "018f0000-0000-7000-8000-000000000096"
  }
}
```

### جدول خلاصه actionهای status

| action | فیلدهای `data` |
|---|---|
| `group.created` | `name`, `description`, `settings{editGroupSettings,sendNewMessages,addOtherMembers,inviteViaLink,joinPolicy}` |
| `group.name_changed` | `name` |
| `group.description_changed` | `description` |
| `group.avatar_changed` | `avatarUrl` |
| `group.settings_updated` | `settings{...}` |
| `group.member_added` | `userIds[]` |
| `group.member_removed` | `userId` |
| `group.member_left` | `userId` |
| `group.member_role_changed` | `userId`, `fromRole`, `toRole`, `systemMessageId` |
| `group.ownership_transferred` | `previousOwnerId`, `newOwnerId`, `newOwnerPreviousRole`, `systemMessageId` |

---

## ۱۷. نمونه فریم کامل receive برای status

```json
{
  "event": "group:receive:message",
  "status": "success",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "messageId": "timeuuid-status-row",
    "sentAtMs": 1732867600000,
    "messageType": 4,
    "senderUserId": "018f0000-0000-7000-8000-000000000010",
    "senderDeviceId": "018f0000-0000-7000-8000-000000000110",
    "epoch": 3,
    "ciphertext": "<e2e-encrypted-base64-of-status-json>",
    "targetMessageId": ""
  }
}
```

بعد از decrypt مثلاً:

```json
{
  "action": "group.name_changed",
  "data": {
    "name": "New Group Name"
  }
}
```

---

## ۱۸. آنچه intentionally خارج از این سند است

- ایونت‌های direct chat / call / bootstrap device (جدا هستند).
- پروتکل رمزنگاری Sender Key / جزئیات الگوریتم (ماژول crypto کلاینت).
- gRPC خام `GroupService` — سند جدا: سرویس `group-messaging-service-v2` (`docs/group-service-frontend-api.md`).

---

*آخرین هم‌ترازی با wire gateway: `participantMobileRevision` / `participantWebRevision`، `messageType` ۱–۴، و قرارداد decrypt وضعیت بخش ۱۶.*
