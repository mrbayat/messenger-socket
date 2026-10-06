# Frontend: `call:status`

راهنمای پیاده‌سازی رویداد `call:status` برای تیم فرانت‌اند / موبایل (کلاینت تماس).

**مخاطب:** تیم‌های فرانت‌اند و موبایل که UI تماس را پیاده می‌کنند.

مرتبط: کاتالوگ کامل رویدادهای تماس در `docs/call-events.md` (بخش ۸.۱۲).

---

## این رویداد چیست؟

`call:status` یک **خواندن ساده** از وضعیت فعلی یک اتاق تماس است. کلاینت `callRoomId` را می‌فرستد و سرور وضعیت ذخیره‌شده‌ی آن تماس را برمی‌گرداند.

- سرور **هیچ چیزی را تغییر نمی‌دهد**: نه وضعیت تماس را، نه عضویت را و نه TTL را.
- به media service (SFU) درخواستی نمی‌رود.
- به طرف مقابل تماس هیچ پیامی ارسال نمی‌شود. پاسخ فقط به همان سوکتی می‌رود که درخواست داده است.

### چه زمانی استفاده شود؟

وقتی کلاینت نمی‌داند تماس هنوز زنده است یا نه و باید تصمیم بگیرد:

| سناریو | سؤالی که کلاینت باید جواب بدهد |
| --- | --- |
| اپ از background برگشته یا kill و دوباره باز شده | UI تماس را برگردانم یا نه؟ |
| گیرنده notification تماس را دیده ولی اپ دیر باز شده | هنوز زنگ بزنم یا تماس تمام شده؟ |
| اتصال سوکت قطع و وصل شده (reconnect) | تماس هنوز `inprogress` است یا باید UI را ببندم؟ |
| کاربر روی notification قدیمی تماس کلیک کرده | تماس وجود دارد یا منقضی شده؟ |

---

## قوانین Wire (مثل بقیه‌ی رویدادهای تماس)

- **ورودی (client → server):** نام رویداد Socket.IO را `call:status` بگذارید و **یک آرگومان JSON** بفرستید. ارسال به‌صورت object یا رشته‌ی `JSON.stringify` شده هر دو پذیرفته می‌شود.
- **خروجی (server → client):** پاسخ‌ها روی کانال ثابت `message` می‌آیند. رویداد واقعی داخل envelope است (`event`، `status`، `data`).
- `userId` و `deviceId` **هرگز** داخل payload فرستاده نمی‌شوند؛ سرور آن‌ها را از session احراز هویت‌شده می‌خواند.
- `callRoomId` باید یک **UUIDv7** باشد، همان شناسه‌ای که از `call:ringing` (پاسخ `call:start` به caller)، `call:incoming` (برای callee) یا `call:accepted` گرفته‌اید.
- همیشه روی `envelope.event` سوییچ کنید، نه فقط `status`. توجه: `call:notfound` عمداً با `status: "success"` می‌آید.

---

## درخواست

```js
socket.emit("call:status", {
  callRoomId: "01927f3a-8c2e-7b4d-9f1a-2c3d4e5f6a7b"
});
```

| فیلد | نوع | اجباری | توضیح |
| --- | --- | --- | --- |
| `callRoomId` | string | بله | شناسه‌ی اتاق تماس؛ باید UUIDv7 معتبر باشد. فاصله‌ی ابتدا و انتها حذف می‌شود. |

فیلد دیگری لازم نیست و فیلدهای اضافه نادیده گرفته می‌شوند.

---

## پاسخ‌ها

برای هر درخواست **دقیقاً یکی** از پاسخ‌های زیر روی کانال `message` می‌آید.

### ۱. موفق: `call:status:ack`

وقتی تماس وجود دارد و کاربر فعلی **caller یا callee** آن است.

```json
{
  "event": "call:status:ack",
  "status": "success",
  "data": {
    "callType": "VIDEO",
    "chatType": "DIRECT",
    "status": "inprogress",
    "callerId": "user-a-id",
    "calleeId": "user-b-id"
  }
}
```

| فیلد | نوع | مقادیر ممکن | توضیح |
| --- | --- | --- | --- |
| `callType` | string | `VOICE` \| `VIDEO` | نوع تماس |
| `chatType` | string | `DIRECT` \| `GROUP` | نوع گفتگو |
| `status` | string | `pending` \| `inprogress` \| `rejected` \| `ended` | وضعیت فعلی تماس (جدول پایین) |
| `callerId` | string | — | شناسه‌ی کاربر تماس‌گیرنده |
| `calleeId` | string | — | شناسه‌ی کاربری که به او زنگ زده شده |

**⚠️ مهم:** پاسخ `call:status:ack` شامل **`callRoomId` نیست**. اگر هم‌زمان برای چند اتاق `call:status` بفرستید، نمی‌توانید تشخیص دهید هر پاسخ مال کدام اتاق است. در هر لحظه برای هر سوکت فقط **یک** درخواست `call:status` در حال انتظار داشته باشید، یا درخواست‌ها را پشت‌سرهم بفرستید.

فیلدهای `callerDeviceId` و `envelopes` عمداً در پاسخ نیستند.

برای تشخیص نقش کاربر فعلی: اگر `callerId` برابر شناسه‌ی کاربر خودتان بود، شما تماس‌گیرنده هستید؛ وگرنه شما callee هستید.

### ۲. پیدا نشد: `call:notfound`

```json
{
  "event": "call:notfound",
  "status": "success",
  "data": {
    "callRoomId": "01927f3a-8c2e-7b4d-9f1a-2c3d4e5f6a7b"
  }
}
```

در **هر دو حالت زیر** همین پاسخ می‌آید و از روی wire قابل تفکیک نیستند (عمداً، تا کسی نتواند اتاق‌های دیگران را کاوش کند):

- اتاق تماس وجود ندارد، یا TTL آن (حدود ۱ ساعت) منقضی شده است.
- کاربر فعلی نه caller است و نه callee.

برای کلاینت معنی هر دو یکی است: **تماسی برای نمایش وجود ندارد**. UI تماس را ببندید.

### ۳. خطاها

درخواست نامعتبر (payload خالی یا خراب، `callRoomId` خالی یا غیر UUIDv7):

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

خطای غیرمنتظره‌ی سرور:

```json
{
  "event": "INTERNAL_SERVER_ERROR",
  "status": "error",
  "data": {
    "code": "INTERNAL_SERVER_ERROR",
    "message": "An unexpected error occurred."
  }
}
```

سوکت احراز هویت‌نشده یا session نامعتبر: middleware احراز هویت `ACCESS_DENIED` می‌فرستد و handler اجرا نمی‌شود.

`code` ثابت است؛ `message` عمومی است و نباید به آن تکیه کرد یا آن را مستقیم به کاربر نشان داد.

---

## معنی `status` و رفتار پیشنهادی کلاینت

| `status` | چه زمانی تنظیم می‌شود | معنی | رفتار پیشنهادی |
| --- | --- | --- | --- |
| `pending` | `call:start` | تماس ساخته شده و هنوز پذیرفته نشده (در حال زنگ خوردن) | **callee:** صفحه‌ی زنگ را نشان دهید / ادامه دهید. **caller:** صفحه‌ی «در حال تماس…» را نگه دارید. |
| `inprogress` | `call:accept` | تماس پذیرفته شده و در جریان است | UI تماس فعال را برگردانید. اگر اتصال media از دست رفته، مسیر reconnect را بروید (پایین). |
| `rejected` | `call:rejected` | callee تماس را رد کرده؛ هیچ media‌ای برقرار نشده | UI را ببندید. می‌توانید «تماس رد شد» نشان دهید. |
| `ended` | `call:leaved` | تماس برقرار بوده و یکی از طرفین خارج شده | UI را ببندید. می‌توانید «تماس پایان یافت» نشان دهید. |

نکات:

- `rejected` و `ended` هر دو **پایانی** هستند. بعد از آن‌ها هیچ رویداد سیگنالینگ دیگری روی این اتاق پذیرفته نمی‌شود. تفاوتشان فقط در **دلیل** پایان تماس است.
- اتاق پایان‌یافته تا انقضای TTL (حدود ۱ ساعت) هنوز قابل خواندن است. یعنی کلاینتی که دیر برگشته، به‌جای `call:notfound` معمولاً `rejected` یا `ended` می‌گیرد و می‌تواند دلیل را به کاربر نشان دهد.
- بعد از انقضای TTL، پاسخ `call:notfound` است.
- callee در حالت `pending` هم می‌تواند `call:status` بفرستد؛ برای این درخواست لازم نیست قبلاً `call:accept` کرده باشد.

---

## الگوی پیشنهادی در کلاینت

```js
let pendingStatusRequest = null; // فقط یک درخواست در هر لحظه

function requestCallStatus(callRoomId) {
  if (pendingStatusRequest) return; // پاسخ callRoomId ندارد؛ موازی نفرستید
  pendingStatusRequest = callRoomId;
  socket.emit("call:status", { callRoomId });
}

socket.on("message", (envelope) => {
  switch (envelope.event) {
    case "call:status:ack": {
      const callRoomId = pendingStatusRequest;
      pendingStatusRequest = null;
      const { status, callType, chatType, callerId, calleeId } = envelope.data;
      const iAmCaller = callerId === currentUserId;

      if (status === "pending") {
        iAmCaller ? showOutgoingCallUI(callRoomId) : showIncomingCallUI(callRoomId);
      } else if (status === "inprogress") {
        restoreActiveCallUI(callRoomId, { callType, chatType });
      } else {
        // rejected | ended
        closeCallUI(callRoomId, { reason: status });
      }
      break;
    }

    case "call:notfound": {
      if (envelope.data.callRoomId === pendingStatusRequest) {
        pendingStatusRequest = null;
      }
      closeCallUI(envelope.data.callRoomId, { reason: "notfound" });
      break;
    }

    case "BAD_REQUEST":
    case "INTERNAL_SERVER_ERROR":
      pendingStatusRequest = null;
      // log؛ در صورت نیاز با تأخیر دوباره تلاش کنید
      break;
  }
});
```

توجه: `call:notfound` توسط چند رویداد تماس دیگر هم ارسال می‌شود (مثلاً `call:accept`، `call:rejected`، `call:leaved`). همیشه `data.callRoomId` را با تماسی که منتظرش هستید مقایسه کنید.

---

## بعد از `inprogress`: آیا media هنوز وصل است؟

`call:status` فقط وضعیت **سیگنالینگ** تماس را می‌گوید، نه وضعیت اتصال WebRTC را.

| وضعیت محلی کلاینت | اقدام |
| --- | --- |
| `RTCPeerConnection` / transport هنوز زنده است | فقط UI را برگردانید. |
| ICE فقط موقتاً `disconnected` شده | `call:restart:ice` (راهنما: `docs/frontend-call-restart-ice.md`) |
| PC / transport بسته شده یا اپ kill شده بود | `call:reconnected` بفرستید، سپس `call:join:with-webrtc` → `call:connect:webrtc` → `call:produce` / `call:consume`. شناسه‌های قدیمی transport را دوباره استفاده نکنید. |

---

## خلاصه‌ی قرارداد

| مورد | مقدار |
| --- | --- |
| نام رویداد ورودی | `call:status` |
| payload ورودی | `{ "callRoomId": "<uuidv7>" }` |
| کانال خروجی | `message` |
| پاسخ موفق | `call:status:ack` با `{ callType, chatType, status, callerId, calleeId }` |
| تماس نیست یا کاربر طرف تماس نیست | `call:notfound` با `{ callRoomId }` (`status: "success"`) |
| خطاها | `BAD_REQUEST`، `INTERNAL_SERVER_ERROR`، `ACCESS_DENIED` (از middleware) |
| دسترسی | فقط caller یا callee تماس |
| اثر جانبی | ندارد (فقط خواندن) |
| ارسال به دیگران | ندارد (پاسخ فقط به همین سوکت) |
| `callRoomId` در ack | **ندارد**؛ درخواست موازی نفرستید |
