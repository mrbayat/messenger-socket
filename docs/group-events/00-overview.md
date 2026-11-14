# ۰. ایونت‌های گروه — راهنمای فرانت‌اند

این پوشه قرارداد **پیاده‌سازی کلاینت** برای چت گروهی روی Socket.IO است.
با همین فایل‌ها باید بتوانید وب / iOS / Android را بدون حدس زدن wire بنویسید.

مخاطب: تیم فرانت‌اند. منبع حقیقت اگر این متن و سرور اختلاف داشتند: کد gateway
(`internal/domain/event/events.go` و handlerهای `groupchat`).

---

## ترتیب خواندن

فایل‌ها شماره‌گذاری شده‌اند. همین ترتیب را برای پیاده‌سازی هم رعایت کنید
(اول fence و دستگاه و کلید، بعد ارسال و تاریخچه، بعد ویرایش و حذف، بعد unread).

| # | فایل | ایونت | جهت |
|---|---|---|---|
| ۰۰ | همین فایل | کلیات | — |
| ۰۱ | [01-errors.md](./01-errors.md) | خطاها و missهای مشترک | سرور → شما |
| ۰۲ | [02-group-fence.md](./02-group-fence.md) | `group:fence` | شما → سرور |
| ۱۷ | [17-group-online-presence.md](./17-group-online-presence.md) | `group:chat:join` / `leave` / `group:members:online` / `group:presence:update` | شما ↔ سرور |
| ۰۳ | [03-group-devices-register.md](./03-group-devices-register.md) | `group:devices:register` | شما → سرور (فقط وب) |
| ۰۴ | [04-group-devices-get.md](./04-group-devices-get.md) | `group:devices:get` | شما → سرور |
| ۰۵ | [05-group-keys-put.md](./05-group-keys-put.md) | `group:keys:put` | شما → سرور |
| ۰۶ | [06-group-keys-get.md](./06-group-keys-get.md) | `group:keys:get` | شما → سرور |
| ۰۷ | [07-group-send-message.md](./07-group-send-message.md) | `group:send:message` | شما → سرور |
| ۰۸ | [08-group-receive-message.md](./08-group-receive-message.md) | `group:receive:message` | سرور → شما |
| ۰۹ | [09-group-messages-list.md](./09-group-messages-list.md) | `group:messages:list` | شما → سرور |
| ۱۰ | [10-group-edit-message.md](./10-group-edit-message.md) | `group:edit:message` | شما → سرور |
| ۱۱ | [11-group-delete-message.md](./11-group-delete-message.md) | `group:delete:message` | شما → سرور |
| ۱۲ | [12-group-delete-message-me.md](./12-group-delete-message-me.md) | `group:delete:message:me` | شما → سرور |
| ۱۳ | [13-group-clear-chat.md](./13-group-clear-chat.md) | `group:clear:chat` | شما → سرور |
| ۱۴ | [14-group-read-mark.md](./14-group-read-mark.md) | `group:read:mark` | شما → سرور |
| ۱۵ | [15-group-unread-get.md](./15-group-unread-get.md) | `group:unread:get` | شما → سرور |
| ۱۶ | [16-group-state-changed.md](./16-group-state-changed.md) | `group:state:changed` | سرور → شما |
| ۱۸ | [18-group-message-receipt.md](./18-group-message-receipt.md) | `group:message:delivered` / `group:message:read` | سرور → دستگاه‌های فرستنده |
ساخت گروه، افزودن عضو، نقش و حذف گروه **ایونت inbound روی این gateway نیستند**.
آن‌ها از سرویس group می‌آیند و اینجا فقط به صورت `group:state:changed` می‌رسند.
لیست پوشه‌های چت شخصی با `chat:folder:sync` (رمزنگاری‌شده روی دستگاه‌های خود کاربر) همگام می‌شود، نه با inbound گروهی.

---

## سیم (wire) — بدون این بخش هیچ ایونتی کار نمی‌کند

### شما → سرور

```ts
socket.emit("group:fence", { groupId });
```

نام ایونت Socket.IO همان نام منطقی است. یک آرگومان JSON بفرستید.

`userId` و `deviceId` را **هرگز** در payload گروه نگذارید. هویت از session
سوکت می‌آید (هدرهای handshake).

### سرور → شما

تقریباً همهٔ فریم‌ها روی کانال ثابت `message` می‌آیند. نام واقعی داخل envelope است:

```json
{
  "event": "group:fence:ack",
  "status": "success",
  "data": {}
}
```

```ts
socket.on("message", (envelope) => {
  switch (envelope.event) {
    case "group:receive:message":
      break;
    case "group:notfound":
      break;
    case "BAD_REQUEST":
      break;
  }
});
```

روی `envelope.event` سوییچ کنید، نه فقط `status`. چند miss مهم
(`group:notfound`, `group:fence:mismatch`, `group:message:notfound`)
عمداً `status: "success"` دارند — notice هستند، نه exception.

Rate-limit روی کانال جدا است: `rate_limit_exceeded`.

---

## شناسه‌ها و encoding

| چیز | نوع روی سیم | مثال استفاده |
|---|---|---|
| `groupId`, `userId`, `deviceId` | **UUIDv7** | گروه، کاربر، دستگاه |
| `messageId`, `targetMessageId`, `beforeMessageId`, `clearedBefore`, `lastReadMessageId` | **TIMEUUID (UUID v1)** | ردیف پیام در GMS |
| `participantHash`, `deviceHash` | hex، ۶۴ کاراکتر، lowercase، بدون `0x` | fence |
| `ciphertext`, `skdm` | **standard base64** | محتوای رمز، کلید فرستنده |

`clientMessageId` رشتهٔ ۱ تا ۱۲۸ کاراکتر است که **شما** می‌سازید (idempotency ارسال/ویرایش).
UUID بودن الزامی نیست.

هرگز ciphertext / skdm را لاگ نکنید.

---

## Fence چیست؟

قبل از **ارسال، ویرایش، و put کلید** باید fence گروه را داشته باشید:

| فیلد | معنی برای کلاینت |
|---|---|
| `epoch` | نسل رمز گروه. با تغییر اعضای فعال بالا می‌رود |
| `participantHash` | digest اعضای فعال. روی send/edit/put-keys می‌فرستید |
| `deviceHash` | digest دستگاه‌های ثبت‌شده. **لیست دستگاه نیست**. اگر با cache یکی بود `group:devices:get` نزنید |
| `userIds` | اعضای فعال فعلی. هیچ‌وقت `null` نیست |

`deviceHash` را روی send / edit / put-keys **نفرستید**.

اگر fence که فرستادید کهنه باشد، `group:fence:mismatch` می‌آید (fence تازه داخلش است).
cache را عوض کنید و با همان `clientMessageId` دوباره بفرستید.

---

## آنلاین در برابر آفلاین

| وضعیت دستگاه | چه می‌شود |
|---|---|
| سوکت باز | `group:receive:message` برای send/edit/delete-everyone؛ hide/clear/read به بقیهٔ دستگاه‌های **همان کاربر** |
| سوکت بسته | هیچ replayای از DeviceEventStore نیست. تاریخچه با `group:messages:list`، بج با `group:unread:get` |

DeviceEventStore مخصوص دایرکت است (per-device). گروه ciphertext مشترک دارد و
تاریخچه در GMS است. روی reconnect، list + unread بزنید؛ منتظر `DEVICE_EVENT_BATCH`
برای پیام گروه نمانید.

---

## یک شکل برای تایم‌لاین

هر ردیف زنده و هر آیتم list همین شکل را دارد
(`group:receive:message` فقط `groupId` اضافه دارد):

| `messageType` | معنی | `ciphertext` | `targetMessageId` |
|---|---|---|---|
| `1` | پیام جدید | base64 | `""` |
| `2` | حذف برای همه | `""` | id پیام اصلی |
| `3` | ویرایش | base64 جدید | id پیام اصلی |

id پایدار پیام در UI همان `messageId` بدنه است (type 1).
ویرایش و حذف را روی `targetMessageId` اعمال کنید و روی `messageId` ردیف کنترل dedupe کنید.

---

## چه چیزی live است و چه چیزی pull

| ایونت | بعد از موفقیت |
|---|---|
| `group:send:message` / `group:edit:message` / `group:delete:message` | ack به سوکت مبدأ؛ سپس `group:receive:message` به اعضای زنده (`userIds`). `userIds: []` یعنی replay — live دوم ندارد |
| `group:delete:message:me` / `group:clear:chat` | همان ack به **همهٔ sessionهای زندهٔ شما** (`RouteToUser`) |
| `group:read:mark` | اگر watermark جلو رفت: `group:read:mark:sync` به sessionهای شما. ack جدا ندارد |
| `group:keys:put` / `group:devices:register` | **هیچ** push به دیگران. بقیه با fence / keys:get می‌فهمند |
| `group:fence` / `group:devices:get` / `group:keys:get` / `group:unread:get` / `group:messages:list` | فقط پاسخ به سوکت صدا‌زننده |

---

## جریان پیشنهادی کلاینت

بعد از `IDENTIFY`:

1. یک listener روی `message` برای
   `group:receive:message`، `group:state:changed`،
   `group:notfound`، `group:fence:mismatch`، `group:message:notfound`.
2. باز کردن گروه:
   `group:fence` (وب و موبایل را در `group_devices` می‌گذارد) →
   اگر وب هستید `group:devices:register` (upsert صریح؛ اختیاری/تکراری) →
   اگر `deviceHash` عوض شد `group:devices:get` و برای دستگاه‌های جدید `group:keys:put` →
   `group:messages:list` صفحهٔ اول.
3. لیست چت‌ها: `group:unread:get` برای گروه‌های روی صفحه.
4. ارسال: fence کش‌شده + `group:send:message`. روی ack پیام را confirm کنید.
   همان `group:receive:message` را با `messageId` حذف تکراری کنید.
5. آفلاین بودید: list + unread. DeviceEventStore گروه را پر نمی‌کند.

---

## محدودیت‌های دسته

| ایونت | سقف |
|---|---|
| `distributions` روی send / edit / put-keys | ۱..۶۴ |
| `queries` روی keys:get | ۱..۶۴ |
| `targetMessageIds` روی delete / hide | ۱..۳۰ (بعد از حذف تکراری) |
| `groupIds` روی unread:get | ۱..N ؛ N پیش‌فرض **۳۰** (`group_messaging.max_unread_groups`) |
| `limit` روی list | ۰ = پیش‌فرض سرور (معمولاً ۱۰۰)؛ در غیر این صورت ۱..همان سقف |

---

## typing گروه

`CHAT_TYPING_START` / `CHAT_TYPING_END` با `chatType: "GROUP"` از قبل روی gateway هستند
و جزو این پوشه نیستند. قرارداد کلی: `docs/frontend-socket-events.md`.
