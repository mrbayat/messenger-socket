# Group Chat — نمونه JSON واقعی Gateway

نمونه‌ها شکل واقعی سوکت در Gateway فعلی هستند.

---

## ۱. `group:sync:batch` با System Message

رکورد سیستمی `messageType: 4` است. محتوا در `systemPayload` به‌صورت **object تو‌در‌تو** می‌آید (Gateway رشتهٔ GMS را parse می‌کند)؛ `ciphertext` معمولاً `""` است. `senderUserId` / `senderDeviceId` هم عیناً از GMS می‌آیند و برای system غالباً خالی‌اند.

```json
{
  "event": "group:sync:batch",
  "status": "success",
  "data": {
    "requestId": "018f5a10-7c3a-7b11-8c2d-9a1b2c3d4e5f",
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "items": [
      {
        "messageId": "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90",
        "sentAtMs": 1710000000000,
        "messageType": 4,
        "senderUserId": "",
        "senderDeviceId": "",
        "epoch": 3,
        "ciphertext": "",
        "targetMessageId": "",
        "systemPayload": {
          "action": "group.member_added",
          "groupId": "018f0000-0000-7000-8000-000000000001",
          "userIds": ["018f2222-0000-7000-8000-0000000000bb"],
          "version": 2,
          "systemMessageId": "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90"
        }
      }
    ],
    "nextCursor": "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90"
  }
}
```

`systemPayload` روی wire یک object است (نه رشتهٔ stringify‌شده). برای ردیف‌های غیرسیستمی `null` است. رویداد زندهٔ متناظر همچنان `group:state:changed` است؛ با `systemMessageId` / `messageId` dedupe کنید.

---

## ۲. فریم‌های sync

همهٔ فیلدهای زیر همیشه روی wire هستند (حتی رشتهٔ خالی و `false`). `requestId` همان UUIDv7 درخواست کلاینت است و روی همهٔ فریم‌های همان استریم تکرار می‌شود.

### `group:sync:started`

`status: "success"`. یک فریم به ازای هر گروه، قبل از کلید و batch.

```json
{
  "event": "group:sync:started",
  "status": "success",
  "data": {
    "requestId": "018f5a10-7c3a-7b11-8c2d-9a1b2c3d4e5f",
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "historyVersion": 7,
    "resyncRequired": false,
    "startCursor": "5c1f3a00-b81d-11f1-9a3e-4d2c8e7f1a90"
  }
}
```

`historyVersion`، `resyncRequired` و `startCursor` عیناً از GMS می‌آیند. `startCursor` می‌تواند `""` باشد.

### `group:sync:sender-keys`

`keys` هرگز `null` نیست. اگر کلیدی نباشد `[]` است.

```json
{
  "event": "group:sync:sender-keys",
  "status": "success",
  "data": {
    "requestId": "018f5a10-7c3a-7b11-8c2d-9a1b2c3d4e5f",
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "keys": [
      {
        "groupId": "018f0000-0000-7000-8000-000000000001",
        "senderDeviceId": "018f1111-0000-7000-8000-0000000000aa",
        "epoch": 3,
        "senderUserId": "018f2222-0000-7000-8000-0000000000bb",
        "skdm": "c2tkbQ=="
      }
    ]
  }
}
```

این فریم `nextCursor`، `historyVersion`، `resyncRequired` و `startCursor` ندارد.

### `group:sync:batch`

`items` هرگز `null` نیست. `nextCursor` همیشه هست و ممکن است `""` باشد.

```json
{
  "event": "group:sync:batch",
  "status": "success",
  "data": {
    "requestId": "018f5a10-7c3a-7b11-8c2d-9a1b2c3d4e5f",
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "items": [],
    "nextCursor": ""
  }
}
```

آیتم غیرخالی همان شکل بخش ۱ است. این فریم `historyVersion`، `resyncRequired` و `startCursor` ندارد.

### `group:sync:done`

یک فریم در پایان موفق کل درخواست. `groups` هرگز `null` نیست. `status` هر گروه متن خام GMS است (`OK`، `GROUP_NOT_FOUND`، `INTERNAL_ERROR` و هر مقدار دیگری که سرویس بفرستد).

```json
{
  "event": "group:sync:done",
  "status": "success",
  "data": {
    "requestId": "018f5a10-7c3a-7b11-8c2d-9a1b2c3d4e5f",
    "groups": [
      {
        "groupId": "018f0000-0000-7000-8000-000000000001",
        "status": "OK",
        "hasMore": true,
        "nextCursor": "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90",
        "resyncRequired": false,
        "historyVersion": 7
      },
      {
        "groupId": "018f0000-0000-7000-8000-000000000002",
        "status": "GROUP_NOT_FOUND",
        "hasMore": false,
        "nextCursor": "",
        "resyncRequired": true,
        "historyVersion": 0
      }
    ]
  }
}
```

`startCursor` روی done نیست. cursor ادامهٔ صفحه `nextCursor` است.

### `group:sync:error`

Envelope این یکی `status: "error"` است. بقیهٔ فریم‌های sync `success` هستند.

```json
{
  "event": "group:sync:error",
  "status": "error",
  "data": {
    "requestId": "018f5a10-7c3a-7b11-8c2d-9a1b2c3d4e5f",
    "code": "TIMEOUT"
  }
}
```

`code` فقط یکی از این‌هاست: `TOO_MANY_CONCURRENT_SYNCS`، `TIMEOUT`، `BAD_REQUEST`، `INTERNAL_ERROR`. `groupId` ندارد. اگر خود `requestId` نامعتبر باشد، به‌جای این فریم ایونت جدا می‌آید:

```json
{
  "event": "BAD_REQUEST",
  "status": "error",
  "data": { "code": "BAD_REQUEST", "message": "The request was invalid." }
}
```

| فریم | `requestId` | `groupId` | `nextCursor` | `historyVersion` | `resyncRequired` | `startCursor` |
|---|---|---|---|---|---|---|
| `group:sync:started` | همیشه | همیشه | ندارد | همیشه | همیشه | همیشه (ممکن است `""`) |
| `group:sync:sender-keys` | همیشه | همیشه | ندارد | ندارد | ندارد | ندارد |
| `group:sync:batch` | همیشه | همیشه | همیشه (ممکن است `""`) | ندارد | ندارد | ندارد |
| `group:sync:done` | همیشه | داخل هر آیتم `groups` | داخل هر آیتم | داخل هر آیتم | داخل هر آیتم | ندارد |
| `group:sync:error` | همیشه | ندارد | ندارد | ندارد | ندارد | ندارد |

---

## ۳. `group:list:ack`

وقتی `groups` غیر `null` است، snapshot کامل ردیف‌های `ListUserGroups` همان کاربر است: هم `isActive: true` و هم `isActive: false`. Gateway فیلتر active-only نمی‌کند. آرایهٔ خالی یعنی هیچ ردیفی نیست.

```json
{
  "event": "group:list:ack",
  "status": "success",
  "data": {
    "version": "c232ab00-9414-11ec-b3c8-9f6bdeced846",
    "synced": true,
    "groups": [
      { "groupId": "018f0000-0000-7000-8000-000000000001", "isActive": true, "createdBy": "018f0000-0000-7000-8000-0000000000aa", "joinedAt": "2026-01-02T03:04:05.123456789Z" },
      { "groupId": "018f0000-0000-7000-8000-000000000002", "isActive": false, "createdBy": "018f0000-0000-7000-8000-0000000000aa", "joinedAt": "2026-02-03T04:05:06Z" }
    ]
  }
}
```

غیبت یک `groupId` از این آرایه یعنی آن گروه دیگر در لیست کاربر نیست. غیرفعال شدن عضویت با حضور همان `groupId` و `isActive: false` اعلام می‌شود، نه با حذف از آرایه.

`synced: false` و `groups: null` یعنی نسخه عوض نشده و این فریم snapshot نیست؛ کش قبلی را عوض نکنید.

```json
{
  "event": "group:list:ack",
  "status": "success",
  "data": {
    "version": "c232ab00-9414-11ec-b3c8-9f6bdeced846",
    "synced": false,
    "groups": null
  }
}
```

---

## ۴. Ackهای delivered / read / delete

### موفق `group:message:delivered:ack`

کل ایونت همیشه `status: "success"` است. نتیجهٔ هر id داخل `items` است. `error` روی موفق `""` است.

```json
{
  "event": "group:message:delivered:ack",
  "status": "success",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "items": [
      {
        "messageId": "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90",
        "applied": true,
        "deliveredCount": 2,
        "expectedRecipientCount": 4,
        "error": ""
      }
    ]
  }
}
```

### جزئی روی همان ack

Gateway آیتم‌های GMS را بدون all-or-nothing برمی‌گرداند. `error` رشتهٔ خام GMS است.

```json
{
  "event": "group:message:delivered:ack",
  "status": "success",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "items": [
      {
        "messageId": "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90",
        "applied": true,
        "deliveredCount": 2,
        "expectedRecipientCount": 4,
        "error": ""
      },
      {
        "messageId": "5c1f3a24-b81d-11f1-9a3e-4d2c8e7f1a90",
        "applied": false,
        "deliveredCount": 0,
        "expectedRecipientCount": 0,
        "error": "MESSAGE_NOT_FOUND"
      }
    ]
  }
}
```

### `group:message:read:ack`

همان الگو، به‌اضافهٔ `readCount`. موفق و ناموفق هر دو داخل یک ack می‌آیند.

```json
{
  "event": "group:message:read:ack",
  "status": "success",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "items": [
      {
        "messageId": "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90",
        "applied": true,
        "deliveredCount": 3,
        "readCount": 1,
        "expectedRecipientCount": 4,
        "error": ""
      },
      {
        "messageId": "5c1f3a24-b81d-11f1-9a3e-4d2c8e7f1a90",
        "applied": false,
        "deliveredCount": 0,
        "readCount": 0,
        "expectedRecipientCount": 0,
        "error": "MESSAGE_NOT_FOUND"
      }
    ]
  }
}
```

خطای کل درخواست (payload نامعتبر یا `InvalidArgument` از GMS) روی خود ack نیست:

```json
{
  "event": "BAD_REQUEST",
  "status": "error",
  "data": { "code": "BAD_REQUEST", "message": "The request was invalid." }
}
```

خرابی زیرساخت:

```json
{
  "event": "INTERNAL_SERVER_ERROR",
  "status": "error",
  "data": { "code": "INTERNAL_SERVER_ERROR", "message": "An unexpected error occurred." }
}
```

### `group:delete:message:ack`

فقط وقتی می‌آید که هیچ آیتمی error نداشته باشد. خطای جزئی ack ناقص ندارد.

موفق:

```json
{
  "event": "group:delete:message:ack",
  "status": "success",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "targetMessageIds": [
      "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90",
      "5c1f3a24-b81d-11f1-9a3e-4d2c8e7f1a90"
    ],
    "userIds": [
      "018f2222-0000-7000-8000-0000000000bb",
      "018f3333-0000-7000-8000-0000000000cc"
    ]
  }
}
```

`userIds` هرگز `null` نیست. آرایهٔ خالی یعنی GMS همهٔ هدف‌ها را replay کرده. بعد از این ack، برای هر حذف موفق `group:receive:message` با `messageType: 2` می‌آید.

اگر حتی یک id خطا داشته باشد، ack حذف نمی‌آید و fan-out هم نمی‌شود. فقط idهای ناموفق روی ایونت جدا برمی‌گردند (متن خطای GMS روی wire نیست):

```json
{
  "event": "group:message:notfound",
  "status": "success",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "targetMessageIds": ["5c1f3a24-b81d-11f1-9a3e-4d2c8e7f1a90"]
  }
}
```

غیرمالک بودن کل batch:

```json
{
  "event": "ACCESS_DENIED",
  "status": "error",
  "data": {
    "code": "ACCESS_DENIED",
    "message": "You do not have permission to perform this action."
  }
}
```
