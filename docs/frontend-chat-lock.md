# راهنمای فرانت‌اند: قفل چت (`chat:lock` / `chat:unlock` / `chat:lock:state`)

> مخاطب: تیم کلاینت (موبایل و وب).
> هدف: پیاده‌سازی قفل/باز کردن چت و همگام‌سازی snapshot رمزشده‌ی وضعیت قفل بین دستگاه‌ها.
> مرجع کلی رویدادها: [`frontend-socket-events.md`](./frontend-socket-events.md).
> فیلد `locked` در `IDENTIFY`: [`frontend-identify-chat-states.md`](./frontend-identify-chat-states.md).

---

## ۱. خلاصه

دو لایه وجود دارد:

| لایه | ایونت‌ها | چه می‌کند |
|---|---|---|
| پرچم سرور | `chat:lock` / `chat:unlock` | `locked` در message-state برای **خود کاربر** |
| همگام‌سازی E2EE | `chat:lock:state` → ack / sync | ciphertext وضعیت قفل بین دستگاه‌های خودتان (مثل `chat:folder:sync`) |

| ایونت inbound (شما → سرور) | پاسخ / push (سرور → شما) | معنی |
|---|---|---|
| `chat:lock` | `chat:lock:ack` | این چت برای **شما** قفل شد |
| `chat:unlock` | `chat:unlock:ack` | قفل این چت برای **شما** برداشته شد |
| `chat:lock:state` (**فقط موبایل**) | `chat:lock:state:ack` به فرستنده؛ `chat:lock:state:sync` به بقیهٔ دستگاه‌ها | snapshot رمزشده‌ی وضعیت قفل |

نکات مهم (پرچم سرور):

- قفل **per-user** است (فقط روی وضعیت چت شما در سرور). طرف مقابل و بقیهٔ اعضای گروه چیزی نمی‌بینند و ایونتی نمی‌گیرند.
- هویت از **session** می‌آید. در JSON فقط `chatId` بفرستید؛ هرگز `userId` / `deviceId` نگذارید.
- بعد از موفقیت، سرور ack را با `RouteToUser` به **همهٔ sessionهای زنده‌ی خودتان** می‌فرستد (از جمله دستگاهی که درخواست را زده).
- دستگاه آفلاین از `IDENTIFY_ACK.chatStates[].locked` بازیابی می‌کند.
- قفل دوباره‌ی چت قفل‌شده (یا unlock دوباره‌ی چت باز) **موفق** است — idempotent.

---

## ۲. قرارداد سیم (wire)

### ۲.۱ Inbound

```ts
socket.emit("chat:lock", { chatId });
socket.emit("chat:unlock", { chatId });
```

```json
{ "chatId": "<UUIDv7>" }
```

| فیلد | نوع | اجباری | توضیح |
|---|---|---|---|
| `chatId` | string (UUIDv7) | بله | شناسه‌ی چت. نامعتبر / خالی → `BAD_REQUEST` |

### ۲.۲ Outbound — روی کانال ثابت `message`

تقریباً همه‌ی فریم‌های سرور روی `message` می‌آیند؛ نام واقعی داخل envelope است:

```json
{
  "event": "chat:lock:ack",
  "status": "success",
  "data": {
    "chatId": "<uuidv7>",
    "deviceId": "<uuidv7>"
  }
}
```

```json
{
  "event": "chat:unlock:ack",
  "status": "success",
  "data": {
    "chatId": "<uuidv7>",
    "deviceId": "<uuidv7>"
  }
}
```

| فیلد | معنی |
|---|---|
| `chatId` | همان چتی که قفل/باز شد |
| `deviceId` | دستگاهی که عمل را انجام داده (session مبدأ) |

```ts
socket.on("message", (envelope) => {
  switch (envelope.event) {
    case "chat:lock:ack":
      // envelope.data: { chatId, deviceId }
      break;
    case "chat:unlock:ack":
      // envelope.data: { chatId, deviceId }
      break;
  }
});
```

روی `envelope.event` سوئیچ کنید، نه فقط روی `status`.

---

## ۳. رفتار کلاینت

### ۳.۱ قفل کردن

1. کاربر قفل را در UI می‌زند.
2. `socket.emit("chat:lock", { chatId })`.
3. منتظر `chat:lock:ack` روی `message` بمانید.
4. در استور محلی برای آن `chatId` مقدار `locked = true` بگذارید (جایگزین کنید، نه toggle).
5. UI قفل را نشان دهد (آیکون، پین/بیومتریک، مخفی کردن پیش‌نمایش پیام — طبق محصول).

### ۳.۲ باز کردن

1. کاربر قفل را برمی‌دارد (بعد از احراز هویت محلی اگر لازم است).
2. `socket.emit("chat:unlock", { chatId })`.
3. روی `chat:unlock:ack` مقدار `locked = false` بگذارید.

### ۳.۳ همگام‌سازی چنددستگاهی

- وقتی دستگاه A قفل می‌کند، دستگاه B (اگر آنلاین باشد) همان `chat:lock:ack` را می‌گیرد → UI را آپدیت کنید.
- اگر `deviceId` روی ack مال **همین** دستگاه شماست، همان درخواست خودتان است؛ اگر مال دستگاه دیگر است، همگام‌سازی از companion است. در هر دو حالت `locked` را از روی **نوع ایونت** ست کنید:
  - `chat:lock:ack` → `locked = true`
  - `chat:unlock:ack` → `locked = false`

### ۳.۴ بازیابی بعد از آفلاین / reconnect

بعد از `IDENTIFY`، برای هر مدخل در `chatStates`:

```ts
chat.locked = state.locked; // boolean؛ هرگز null نیست
```

این منبع حقیقت برای دستگاه‌هایی است که هنگام lock/unlock آفلاین بودند. جزئیات delta توکن: [`frontend-identify-chat-states.md`](./frontend-identify-chat-states.md).

### ۳.۵ Optimistic UI (اختیاری)

می‌توانید قبل از ack، UI را عوض کنید؛ ولی **منبع نهایی** همیشه ack یا `chatStates.locked` است. اگر `BAD_REQUEST` / `INTERNAL_SERVER_ERROR` آمد، به حالت قبلی برگردید.

---

## ۴. خطاها

| پاسخ | معنی | کار کلاینت |
|---|---|---|
| `BAD_REQUEST` | payload خراب / `chatId` نامعتبر | UI را rollback کنید؛ دوباره با id معتبر نفرستید تا درست شود |
| `INTERNAL_SERVER_ERROR` | session ناقص یا خطای زیرساختی | بعداً retry؛ در صورت نیاز بعد از reconnect از `IDENTIFY` بخوانید |
| `rate_limit_exceeded` | زیاد زده‌اید (روی کانال جدا، نه `message`) | صبر و retry با backoff |

این دو ایونت `group:notfound` / `call:notfound` برنمی‌گردانند. قفل روی ردیف وضعیت **خود شما** است؛ نبودن عضویت گروهی جداگانه اینجا چک نمی‌شود.

---

## ۵. `chat:lock:state` — همگام‌سازی E2EE (فقط موبایل)

Twin ساختاری `chat:folder:sync`، با دو تفاوت مهم:

1. **فقط `user.mobile`** — وب → `ACCESS_DENIED` (قبل از persist).
2. نام fan-out با inbound فرق دارد: companions می‌گیرند `chat:lock:state:sync`.

### ۵.۱ Inbound

```ts
// فقط از کلاینت موبایل
socket.emit("chat:lock:state", [
  { deviceId: companionDeviceId, ciphertext: base64Ciphertext },
]);
```

| | |
|---|---|
| شکل | **آرایهٔ سطح‌بالا** `[1..2]` از `{ deviceId, ciphertext }` — بدون object پوششی |
| سقف | حداکثر **۲** آیتم |
| `deviceId` | UUIDv7 دستگاه مقصد |
| `ciphertext` | base64 استاندارد؛ حداکثر ۶۵۵۳۶ کاراکتر |
| دستگاه مبدأ | اگر در لیست باشد، سرور آن را skip می‌کند (محلی اعمال کرده‌اید) |

### ۵.۲ Ack به فرستنده

```json
{
  "event": "chat:lock:state:ack",
  "status": "success",
  "data": {}
}
```

بعد از Persist موفق می‌آید؛ یعنی ردیف‌ها در DeviceEventStore نوشته شده‌اند.

### ۵.۳ Sync به دستگاه‌های دیگر (+ replay)

```json
{
  "event": "chat:lock:state:sync",
  "status": "success",
  "data": {
    "deviceEventSeq": 42,
    "senderDeviceId": "<mobile-origin>",
    "ciphertext": "<base64>"
  }
}
```

- روی کانال `message` و داخل `DEVICE_EVENT_BATCH` با **همین** نام `chat:lock:state:sync`.
- `syncedAt` روی سیم نیست؛ فقط داخل ciphertext اگر لازم است.
- با `deviceEventSeq` dedupe / last-write کنید.
- gateway ciphertext را decrypt نمی‌کند.

### ۵.۴ خطاها

| پاسخ | معنی |
|---|---|
| `ACCESS_DENIED` | نقش session موبایل نیست |
| `BAD_REQUEST` | آرایه خالی / بیش از ۲ / uuid یا base64 خراب |
| `INTERNAL_SERVER_ERROR` | Persist شکست؛ retry مجاز است (ردیف تازه با seq تازه) |

---

## ۶. چه چیزی نیست

- **Block کاربر نیست.** با `USER_BLOCKED` قاطی نکنید.
- **پین چت / پین پیام نیست.** (`PIN_CHAT_SYNC`، `directchat:pin:message`)
- **آرشیو / پوشه نیست.** (`ARCHIVE_CHAT_SYNC`، `chat:folder:sync`)
- `chat:lock` / `chat:unlock` به طرف مقابل push نمی‌شوند و DeviceEventStore ندارند؛ آفلاین از `IDENTIFY.chatStates.locked`.
- `chat:lock:state` فقط بین دستگاه‌های **خودتان** است و ciphertext دارد.

---

## ۷. TypeScript نمونه

```ts
type ChatLockAck = {
  chatId: string;
  deviceId: string;
};

type ChatLockStateSync = {
  deviceEventSeq: number;
  senderDeviceId: string;
  ciphertext: string;
};

function lockChat(chatId: string) {
  socket.emit("chat:lock", { chatId });
}

function unlockChat(chatId: string) {
  socket.emit("chat:unlock", { chatId });
}

/** Mobile only — 1..2 companion ciphertexts. */
function syncLockState(
  items: Array<{ deviceId: string; ciphertext: string }>,
) {
  socket.emit("chat:lock:state", items);
}

socket.on("message", (envelope: { event: string; status: string; data: unknown }) => {
  if (envelope.event === "chat:lock:ack") {
    const { chatId } = envelope.data as ChatLockAck;
    setChatLocked(chatId, true);
    return;
  }
  if (envelope.event === "chat:unlock:ack") {
    const { chatId } = envelope.data as ChatLockAck;
    setChatLocked(chatId, false);
    return;
  }
  if (envelope.event === "chat:lock:state:ack") {
    // persist ok; optional UI settle
    return;
  }
  if (envelope.event === "chat:lock:state:sync") {
    const data = envelope.data as ChatLockStateSync;
    applyDecryptedLockState(data.ciphertext, data.deviceEventSeq);
    return;
  }
});

function applyChatStates(
  states: Array<{ chatId: string; locked: boolean /* ... */ }>,
) {
  for (const s of states) {
    setChatLocked(s.chatId, s.locked);
  }
}
```

---

## ۸. چک‌لیست پیاده‌سازی

- [ ] Listener روی `message` برای `chat:lock:ack` و `chat:unlock:ack`
- [ ] Emit فقط با `{ chatId }`؛ بدون `userId` / `deviceId` در payload
- [ ] آپدیت `locked` روی ack (همه‌ی دستگاه‌ها، از جمله مبدأ)
- [ ] اعمال `chatStates[].locked` بعد از هر `IDENTIFY_ACK`
- [ ] قفل دوباره‌ی چت قفل‌شده / unlock دوباره‌ی چت باز را خطا ندانید
- [ ] UI قفل را فقط برای خود کاربر نشان دهید
- [ ] موبایل: emit `chat:lock:state` با آرایهٔ ۱..۲؛ listen برای `chat:lock:state:ack` و `chat:lock:state:sync`
- [ ] وب: این ایونت را emit نکند (یا `ACCESS_DENIED` را handle کند)
- [ ] replay: `chat:lock:state:sync` داخل `DEVICE_EVENT_BATCH`
