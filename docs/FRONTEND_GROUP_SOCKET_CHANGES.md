# راهنمای تغییرات Socket.IO سرویس‌های گروه (Frontend Integration Guide)

این سند تمام تغییرات جدید و Breaking Changeهای رویدادهای Socket.IO مرتبط با **گروه (Group Messaging)** در `socket-gateway-service` را برای پیاده‌سازی در تیم Frontend پوشش می‌دهد.

> **نکتهٔ عمومی دربارهٔ Envelope:** تمام رویدادهای خروجی سرور روی کانال `"message"` و با ساختار استاندارد زیر ارسال می‌شوند:
> ```json
> {
>   "event": "<event-name>",
>   "status": "success" | "error",
>   "data": { ... }
> }
> ```

---

## ۱. خلاصهٔ تغییرات (Breaking Changes & Additions)

| تغییر | جزئیات |
|---|---|
| **حذف‌شده** | `group:unread:get` (`group:unread:get:ack`) — کاملاً حذف شد. |
| **حذف‌شده** | `group:messages:list` (`group:messages:list:ack`) — کاملاً حذف شد. |
| **تغییر رفتار** | `group:chat:join` و `group:chat:leave` دیگر read watermark (`MarkGroupRead`) را ثبت نمی‌کنند؛ اما منطق عضویت و Presence (`group:members:online` و `group:presence:update`) کاملاً بدون تغییر باقی مانده است. |
| **جدید** | `group:sync` (جایگزین استریمینگ برای سینک تاریخچهٔ چندین گروه) با خروجی‌های `group:sync:batch`، `group:sync:done` و `group:sync:error`. |
| **به‌روزرسانی‌شده** | `group:send:message` و `group:receive:message` اکنون از `messageType: 4` (پیام‌های Status / System) پشتیبانی می‌کنند. |
| **به‌روزرسانی‌شده** | سقف تعداد `messageIds` در `group:message:delivered` و `group:message:read` برابر **۱۵** (`1..15`) است. |

---

## ۲. تغییرات `group:send:message` (پشتیبانی از `messageType: 4` — Status)

کلاینت اکنون می‌تواند علاوه بر پیام‌های عادی (`body`)، پیام‌های وضعیت گروه (`status` — مثل رویدادهای سیستمی/وضعیتی رمزنگاری‌شده) را با `messageType: 4` ارسال کند.

### مقادیر `messageType`

| مقدار | نام | وضعیت در `group:send:message` | توضیح |
|---|---|---|---|
| حذف‌شده / `0` | Body (پیش‌فرض) | مجاز (تبدیل به `1`) | پیام متنی/مدیای عادی (سازگار با کلاینت‌های قبلی) |
| `1` | `BODY` | مجاز | پیام عادی |
| `2` | `DELETE` | **رد می‌شود (`BAD_REQUEST`)** | باید از `group:delete:message` استفاده شود |
| `3` | `EDIT` | **رد می‌شود (`BAD_REQUEST`)** | باید از `group:edit:message` استفاده شود |
| `4` | `STATUS` | **مجاز (جدید)** | پیام وضعیت/سیستمی گروه |

### ورودی `group:send:message` (Client → Server)

```ts
interface GroupSendMessagePayload {
  groupId: string;           // UUIDv7 (الزامی)
  clientMessageId: string;   // 1..128 کاراکتر (الزامی، کلید idempotency)
  epoch: number;             // >= 1 (الزامی)
  participantHash: string;   // 64 کاراکتر hex (32 بایت)
  ciphertext: string;        // standard base64 غیرخالی (الزامی)
  messageType?: 0 | 1 | 4;   // اختیاری؛ 0 یا omit => 1 (BODY)، 4 => STATUS
  distributions?: Array<{    // اختیاری، حداکثر 64 مورد
    recipientUserId: string;   // UUIDv7
    recipientDeviceId: string; // UUIDv7
    skdm: string;              // standard base64 غیرخالی
  }>;
}
```

**مثال ارسال پیام Status (`messageType: 4`):**
```json
{
  "groupId": "018f0000-0000-7000-8000-000000000010",
  "clientMessageId": "018f0000-0000-7000-8000-000000000099",
  "epoch": 3,
  "participantHash": "a1b2c3... (64 hex chars)",
  "ciphertext": "SGVsbG8gc3RhdHVz",
  "messageType": 4,
  "distributions": []
}
```

### خروجی‌ها

1. **`group:send:message:ack`** (فقط به سوکت ارسال‌کننده):
```json
{
  "event": "group:send:message:ack",
  "status": "success",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000010",
    "messageId": "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
    "clientMessageId": "018f0000-0000-7000-8000-000000000099",
    "sentAtMs": 1732440000000,
    "epoch": 3,
    "userIds": ["..."],
    "revision": 0
  }
}
```

2. **`group:receive:message`** (ارسال زنده به تمام سشن‌های فعال اعضای گروه از جمله فرستنده):
```json
{
  "event": "group:receive:message",
  "status": "success",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000010",
    "messageId": "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
    "sentAtMs": 1732440000000,
    "messageType": 4,
    "senderUserId": "018f0000-0000-7000-8000-000000000001",
    "senderDeviceId": "018f0000-0000-7000-8000-000000000002",
    "epoch": 3,
    "ciphertext": "SGVsbG8gc3RhdHVz",
    "targetMessageId": "",
    "revision": 0
  }
}
```
> **نکته برای Frontend:** روی `group:receive:message` و `group:sync:batch`، مقدار `messageType` می‌تواند `1` (body)، `2` (delete)، `3` (edit) یا `4` (status) باشد. روی `messageType: 4`، فیلدهای `targetMessageId` خالی (`""`) و `revision` برابر `0` هستند.

---

## ۳. سرویس جدید `group:sync` (سینک استریمینگ تاریخچهٔ گروه‌ها)

سرویس `group:sync` جایگزین `group:messages:list` و `group:unread:get` شده است. کلاینت لیستی از گروه‌ها و آخرین cursor ذخیره‌شدهٔ محلی خود را می‌فرستد و سرور پیام‌های جدیدتر را به‌صورت **Batchهای پی‌درپی (Streaming)** برمی‌گرداند و در پایان وضعیت نهایی تمام گروه‌ها را در یک رویداد `group:sync:done` اعلام می‌کند.

### ۳.۱. درخواست ورودی: `group:sync` (Client → Server)

```ts
interface GroupSyncRequest {
  requestId: string; // UUIDv7 الزامی — برای تطبیق batchها، done و error با این درخواست
  groups: Array<{    // بین 1 تا 5 گروه یکتا (گروه‌های تکراری با حفظ اولین مورد dedup می‌شوند)
    groupId: string;        // UUIDv7 (الزامی)
    lastMessageId?: string; // TIMEUUID (UUIDv1) یا رشتهٔ خالی "" برای شروع از ابتدا (floor مجاز)
  }>;
}
```

**مثال:**
```json
{
  "requestId": "018f0000-0000-7000-8000-000000000101",
  "groups": [
    {
      "groupId": "018f0000-0000-7000-8000-000000000010",
      "lastMessageId": "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
    },
    {
      "groupId": "018f0000-0000-7000-8000-000000000011",
      "lastMessageId": ""
    }
  ]
}
```

**قوانین اعتبارسنجی ورودی:**
- `requestId` باید حتماً **UUIDv7** معتبر باشد (اگر نامعتبر یا خالی باشد، خطای عمومی `BAD_REQUEST` برمی‌گردد).
- تعداد گروه‌های یکتا باید بین `1` تا `5` باشد (`max_sync_groups: 5`).
- هر `groupId` باید UUIDv7 معتبر باشد.
- هر `lastMessageId` اگر خالی (`""`) نباشد باید **TIMEUUID (UUIDv1)** معتبر باشد.
- اگر `requestId` معتبر باشد ولی یکی از فیلدهای `groups` نامعتبر باشد، رویداد `group:sync:error` با `code: "BAD_REQUEST"` و همان `requestId` برمی‌گردد.

---

### ۳.۲. رویدادهای خروجی سرور (Server → Client)

تمام رویدادهای زیر **فقط به سوکت درخواست‌کننده** ارسال می‌شوند.

#### الف) `group:sync:batch` (۰ تا N بار به ازای هر درخواست)
هر Batch بلافاصله پس از آماده شدن از سرور ارسال می‌شود.

```ts
interface GroupSyncBatchData {
  requestId: string;
  groupId: string;
  items: Array<{
    messageId: string;       // TIMEUUID
    sentAtMs: number;        // Unix ms
    messageType: 1 | 2 | 3 | 4; // 1=body, 2=delete, 3=edit, 4=status
    senderUserId: string;
    senderDeviceId: string;
    epoch: number;
    ciphertext: string;      // standard base64 (روی delete رشتهٔ خالی "")
    targetMessageId: string; // روی body/status خالی ""؛ روی edit/delete برابر messageId اصلی
    revision: number;        // 0 روی body/status؛ target.revision+1 روی edit/delete
  }>; // هرگز null نیست (ممکن است [] باشد)
  nextCursor: string;        // عیناً از سرور — برای ذخیرهٔ checkpoint محلی
}
```

**مثال:**
```json
{
  "event": "group:sync:batch",
  "status": "success",
  "data": {
    "requestId": "018f0000-0000-7000-8000-000000000101",
    "groupId": "018f0000-0000-7000-8000-000000000010",
    "items": [
      {
        "messageId": "6ba7b810-9dad-11d1-80b4-00c04fd430c9",
        "sentAtMs": 1732440001234,
        "messageType": 1,
        "senderUserId": "018f0000-0000-7000-8000-000000000001",
        "senderDeviceId": "018f0000-0000-7000-8000-000000000002",
        "epoch": 3,
        "ciphertext": "SGVsbG8=",
        "targetMessageId": "",
        "revision": 0
      }
    ],
    "nextCursor": "6ba7b810-9dad-11d1-80b4-00c04fd430c9"
  }
}
```

#### ب) `group:sync:done` (دقیقاً ۱ بار در پایان موفق)
پس از پایان تمام batchها، وضعیت نهایی هر گروه در یک پیام `group:sync:done` ارسال می‌شود.

```ts
interface GroupSyncDoneData {
  requestId: string;
  groups: Array<{
    groupId: string;
    status: "OK" | "NOT_GROUP_DEVICE" | "INTERNAL_ERROR" | string;
    hasMore: boolean;        // اگر true باشد، کلاینت باید با nextCursor یک group:sync دیگر بفرستد
    nextCursor: string;      // آخرین cursor اسکن‌شده برای ادامهٔ sync
    resyncRequired: boolean; // اگر true باشد، lastMessageId ارسالی از کف/retention قدیمی‌تر بوده و کلاینت باید state محلی گروه را ریست/بازسازی کند
  }>; // هرگز null نیست
}
```

**مثال:**
```json
{
  "event": "group:sync:done",
  "status": "success",
  "data": {
    "requestId": "018f0000-0000-7000-8000-000000000101",
    "groups": [
      {
        "groupId": "018f0000-0000-7000-8000-000000000010",
        "status": "OK",
        "hasMore": true,
        "nextCursor": "6ba7b810-9dad-11d1-80b4-00c04fd430c9",
        "resyncRequired": false
      },
      {
        "groupId": "018f0000-0000-7000-8000-000000000011",
        "status": "NOT_GROUP_DEVICE",
        "hasMore": false,
        "nextCursor": "",
        "resyncRequired": false
      }
    ]
  }
}
```

#### ج) `group:sync:error` (در صورت خطای سطح درخواست)
در صورت بروز خطای سطح درخواست، **فقط** `group:sync:error` ارسال می‌شود و دیگر `group:sync:done` ارسال نخواهد شد.

```ts
interface GroupSyncErrorData {
  requestId: string;
  code:
    | "TOO_MANY_CONCURRENT_SYNCS"
    | "TIMEOUT"
    | "BAD_REQUEST"
    | "INTERNAL_ERROR";
}
```

**مثال:**
```json
{
  "event": "group:sync:error",
  "status": "error",
  "data": {
    "requestId": "018f0000-0000-7000-8000-000000000101",
    "code": "TOO_MANY_CONCURRENT_SYNCS"
  }
}
```

| کد خطا (`code`) | علت | اقدام پیشنهادی Frontend |
|---|---|---|
| `TOO_MANY_CONCURRENT_SYNCS` | بیش از ۵ استریم `group:sync` هم‌زمان روی همین سوکت باز است | صبر تا پایان یکی از syncهای فعال، سپس retry با `requestId` جدید |
| `TIMEOUT` | استریم بیش از ۶۰ ثانیه طول کشید | ذخیرهٔ آخرین `nextCursor` دریافت‌شده در batchهای قبلی و retry با `requestId` جدید |
| `BAD_REQUEST` | خطای اعتبارسنجی در `groups` (در حالی که `requestId` معتبر بوده) | بررسی ساختار `groupId` / `lastMessageId` / تعداد گروه‌ها (`1..5`) |
| `INTERNAL_ERROR` | خطای داخلی سرور یا قطع ناگهانی GMS | Backoff و retry از آخرین `nextCursor` ذخیره‌شده |

---

## ۴. نکات مهم پیاده‌سازی برای Frontend

1. **مدیریت هم‌زمانی (Concurrency):**
   - هر سوکت می‌تواند تا **۵ درخواست `group:sync` هم‌زمان** باز داشته باشد (به‌ازای هر درخواست یک `requestId` یکتای UUIDv7 بسازید).
   - ارسال درخواست جدید، درخواست‌های قبلی را لغو نمی‌کند.
   - اگر تعداد گروه‌های کاربر بیش از ۵ باشد، آن‌ها را در دسته‌های ۵تایی تقسیم کنید (مثلاً حداکثر ۳ تا ۵ دسته هم‌زمان).
2. **Rate Limit مستقل:**
   - رویداد `group:sync` دارای باکت Rate Limit مستقل است (`capacity: 6`, `refill: 1/sec`) و مصرف آن روی سایر رویدادهای گروه (مثل ارسال پیام) اثر نمی‌گذارد.
3. **استفاده از `nextCursor` (مهم):**
   - همیشه مقدار `nextCursor` را **عیناً از سرور** (از `group:sync:batch` یا `group:sync:done`) ذخیره کنید و آن را خودتان از روی آخرین `item.messageId` محاسبه نکنید (چون ممکن است رکوردهایی فیلتر/حذف شده باشند ولی cursor جلو رفته باشد).
   - پس از هر `group:sync:batch` می‌توانید `nextCursor` را به‌صورت checkpoint ذخیره کنید تا در صورت قطع اتصال یا timeout، ادامهٔ sync از همان نقطه انجام شود.
4. **ادامهٔ سینک (`hasMore` و `resyncRequired`):**
   - اگر در `group:sync:done` برای گروهی `hasMore: true` بود، یک `group:sync` جدید با `lastMessageId: nextCursor` برای آن گروه بفرستید.
   - اگر `resyncRequired: true` بود، cursor محلی قدیمی‌تر از کف/retention بوده است؛ state محلی آن گروه را بر اساس پیام‌های دریافتی بازسازی کنید.
   - اگر `status: "NOT_GROUP_DEVICE"` بود، این دستگاه در آن گروه عضو/ثبت نشده است و نباید برای آن retry کورکورانه انجام داد.
5. **تلفیق با پیام‌های زنده (`group:receive:message`):**
   - پیام‌های زندهٔ `group:receive:message` هم‌زمان با اجرای `group:sync` ممکن است برسند.
   - کلاینت باید پیام‌ها را بر اساس `messageId` (TIMEUUID) **dedupe** و مرتب‌سازی کند.
6. **قطع اتصال (Disconnect):**
   - در صورت قطع شدن Socket.IO، سرور تمام استریم‌های فعال آن سوکت را فوراً متوقف می‌کند و دیگر `group:sync:done` یا `group:sync:error` ارسال نمی‌کند. پس از reconnect و `IDENTIFY`، کلاینت باید syncهای ناتمام را از آخرین `nextCursor` ذخیره‌شده مجدداً شروع کند.
7. **سقف Batch در Receiptها:**
   - در `group:message:delivered` و `group:message:read`، آرایهٔ `messageIds` حداکثر **۱۵** شناسهٔ یکتا می‌پذیرد (`1..15`).
