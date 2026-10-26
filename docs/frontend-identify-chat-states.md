# راهنمای فرانت‌اند: تغییرات `IDENTIFY` و وضعیت چت‌ها (`chatStates`)

> مخاطب: تیم کلاینت (موبایل و وب).
> هدف: هر چیزی که برای پیاده‌سازی تغییرات `IDENTIFY` / `IDENTIFY_ACK` و تیک‌های delivered/seen لازم است، در یک جا.
> مرجع کامل همه‌ی رویدادها همچنان `frontend-socket-events.md` است؛ این سند فقط تغییرات را توضیح می‌دهد.

---

## ۱. خلاصه‌ی تغییرات

| چه چیزی | قبلاً | حالا |
| --- | --- | --- |
| وضعیت چت‌ها در `IDENTIFY_ACK` | `messageStates`: هر بار **همه‌ی** چت‌ها، فقط cursorهای خودِ کاربر | `chatStates`: فقط چت‌های **تغییرکرده**، هم تیک‌های طرف مقابل (`peer*`) هم وضعیت خودم (`my*`) و `unreadCount` |
| شمارنده‌ی خوانده‌نشده | وجود نداشت | `unreadCount` برای هر چت، از سرور |
| تیک پیام‌های من وقتی آفلاین بودم | به دستگاهی که آفلاین بود نمی‌رسید | در `chatStates[].peerSeenMsgId` / `peerDeliveredMsgId` می‌آید |
| ارسال دوباره‌ی پیام (resend) | ممکن بود `messageId` ِ سرور عوض شود | در ۲۴ ساعت همان `messageId` و `timestamp` برمی‌گردد |
| `messageStates` | داده داشت | **deprecated**؛ همیشه `[]` |
| درخواست `IDENTIFY` | `lastDeviceEventSeq`، `appState` | به‌علاوه‌ی `chatStatesUpdatedAfterMs` |

هیچ تغییری breaking نیست: کلاینت قدیمی همچنان کار می‌کند (فقط `messageStates` خالی می‌گیرد).

---

## ۲. درخواست `IDENTIFY`

بعد از هر اتصال (و هر reconnect) یک بار بفرستید:

```json
{
  "lastDeviceEventSeq": 42,
  "appState": "foreground",
  "chatStatesUpdatedAfterMs": 1760000060000
}
```

| فیلد | نوع | اجباری | توضیح |
| --- | --- | --- | --- |
| `lastDeviceEventSeq` | int64 | خیر (پیش‌فرض `0`) | بزرگ‌ترین `deviceEventSeq` که اعمال کرده‌اید. منفی ← `BAD_REQUEST` و قطع اتصال. (بدون تغییر) |
| `appState` | string | خیر (پیش‌فرض `foreground`) | `"foreground"` یا `"background"`. در background اتصال برای دریافت پیام می‌ماند ولی کاربر **آنلاین نشان داده نمی‌شود**. هر مقدار دیگر ← `BAD_REQUEST` و قطع اتصال. (بدون تغییر) |
| `chatStatesUpdatedAfterMs` | int64 | خیر (پیش‌فرض `0`) | **جدید.** مقدار `chatStatesNextUpdatedAfterMs` از `IDENTIFY_ACK` ِ قبلی. `0` یعنی «همه‌ی چت‌ها را بده». منفی ← `BAD_REQUEST` و قطع اتصال. |

بدنه‌ی خالی هم معتبر است (همه‌ی فیلدها پیش‌فرض می‌گیرند).

---

## ۳. پاسخ `IDENTIFY_ACK`

```json
{
  "event": "IDENTIFY_ACK",
  "status": "success",
  "data": {
    "profile": { "id": "<your userId>" },
    "config": { "socket": { "...": "..." }, "contacts": {}, "chat": {}, "call": {} },
    "devices": ["<otherDeviceId>"],
    "messageStates": [],
    "chatStates": [
      {
        "chatId": "<chatId>",
        "peerSeenMsgId": "0192…",
        "peerDeliveredMsgId": "0192…",
        "mySeenMsgId": "0192…",
        "myDeliveredMsgId": "",
        "unreadCount": 3,
        "pinnedMsgIds": [],
        "locked": false
      }
    ],
    "chatStatesNextUpdatedAfterMs": 1760000120000
  }
}
```

`profile`، `config` و `devices` تغییری نکرده‌اند.

### ۳.۱ `chatStates[]` — هر فیلد

هر مدخل یک **snapshot ِ کامل** از یک چت است، از دید **کاربر فعلی**.

| فیلد | معنی | کاربرد در UI |
| --- | --- | --- |
| `chatId` | شناسه‌ی چت | کلید merge با داده‌ی محلی |
| `peerDeliveredMsgId` | آخرین پیام **من** که به **یکی از دستگاه‌های طرف مقابل** رسیده | تیک دوتایی (delivered) برای همه‌ی پیام‌های من تا این id |
| `peerSeenMsgId` | آخرین پیام **من** که طرف مقابل **دیده** | تیک آبی (seen) برای همه‌ی پیام‌های من تا این id |
| `myDeliveredMsgId` | آخرین پیامِ رسیده به **من** که یکی از دستگاه‌های **خودم** delivered کرده | معمولاً برای UI لازم نیست؛ برای اینکه بدانید لازم است دوباره `DELIVERED_ACK` بفرستید یا نه |
| `mySeenMsgId` | آخرین پیامِ رسیده به **من** که یکی از دستگاه‌های **خودم** دیده | همگام‌سازی «خوانده شد» بین دستگاه‌های من (مثلاً روی وب خواندم، موبایل هم بداند) |
| `unreadCount` | تعداد پیام‌های خوانده‌نشده‌ی من در این چت | badge ِ چت |
| `pinnedMsgIds` | پیام‌های پین‌شده‌ی این چت (هرگز `null`؛ بدون پین `[]`) | ترتیب/نشان پین در UI |
| `locked` | قفل چت از دید **همین کاربر** (`true` / `false`) | نمایش قفل؛ زنده با `chat:lock` / `chat:unlock` و ackهایشان |

قواعد:

- **رشته‌ی خالی (`""`)** یعنی آن cursor هنوز هیچ‌وقت حرکت نکرده (مثلاً طرف مقابل هنوز هیچ پیامی را ندیده). آن را «بدون تیک» تفسیر کنید، نه خطا.
- همه‌ی idها UUIDv7 هستند و **ترتیب زمانی** دارند؛ «تا این id» یعنی همه‌ی پیام‌هایی که id شان کوچک‌تر یا مساوی است. مقایسه‌ی رشته‌ای lowercase ِ دو UUIDv7 همان ترتیب زمانی را می‌دهد.
- تیک‌ها **یکنوا** هستند: سرور هیچ cursor ای را عقب نمی‌برد. در کلاینت هم اگر مقدار محلی جلوتر بود، عقب نبرید (`max(local, server)`).
- `unreadCount` را **جایگزین** مقدار محلی کنید (max نگیرید)؛ مقدار سرور مرجع است.
- آرایه‌ی `[]` معتبر است و یعنی «از آخرین بار چیزی عوض نشده» — **نه** «هیچ چتی ندارید». چت‌های محلی را پاک نکنید.

### ۳.۲ `chatStatesNextUpdatedAfterMs` — توکن delta

- این مقدار را **ذخیره کنید** (ماندگار، per-account روی همان دستگاه) و در `IDENTIFY` ِ بعدی به‌عنوان `chatStatesUpdatedAfterMs` برگردانید.
- **مبهم (opaque)** است: آن را با ساعت مقایسه نکنید، تغییر ندهید، و خودتان نسازید. فقط ذخیره و برگشت.
- سرور یک دقیقه هم‌پوشانی عمداً در توکن می‌گذارد، پس یک چت ممکن است در دو `IDENTIFY` ِ پشت‌سرهم تکرار شود. چون هر مدخل snapshot ِ کامل است، اعمال دوباره بی‌خطر است.
- چه وقت `0` بفرستید:
  - نصب اول، logout/login، یا تعویض حساب.
  - وقتی دیتابیس محلی پاک شده یا به آن اعتماد ندارید.
  - وقتی هنوز هیچ توکنی ذخیره نکرده‌اید.

### ۳.۳ وقتی سرور نتوانست وضعیت‌ها را بخواند

اگر سرویس وضعیت چت در دسترس نباشد، `IDENTIFY` **شکست نمی‌خورد**:

- `chatStates` برابر `[]` است؛
- `chatStatesNextUpdatedAfterMs` برابر **همان مقداری است که خودتان فرستادید**.

پس اگر همیشه توکن برگشتی را ذخیره کنید، اتصال بعدی همان پنجره را دوباره می‌پرسد و چیزی از دست نمی‌رود. هیچ منطق خاصی لازم نیست.

### ۳.۴ `messageStates` (deprecated)

- همیشه `[]` است و دیگر داده‌ای ندارد.
- فقط برای اینکه نسخه‌های قدیمی کلاینت هنگام parse به مشکل نخورند نگه داشته شده.
- **در کد جدید از آن استفاده نکنید** و به آن وابسته نشوید؛ بعد از اینکه همه‌ی کلاینت‌ها به `chatStates` رفتند، حذف می‌شود.

---

## ۴. الگوریتم پیشنهادی کلاینت

```ts
// on connect / reconnect
const token = storage.get("chatStatesToken") ?? 0;
socket.emit("IDENTIFY", {
  lastDeviceEventSeq: storage.get("lastDeviceEventSeq") ?? 0,
  appState: isForeground ? "foreground" : "background",
  chatStatesUpdatedAfterMs: token,
});

// on IDENTIFY_ACK
function onIdentifyAck(data) {
  for (const s of data.chatStates) {
    const chat = db.chats.getOrCreate(s.chatId);
    chat.peerDeliveredMsgId = maxV7(chat.peerDeliveredMsgId, s.peerDeliveredMsgId);
    chat.peerSeenMsgId      = maxV7(chat.peerSeenMsgId,      s.peerSeenMsgId);
    chat.myDeliveredMsgId   = maxV7(chat.myDeliveredMsgId,   s.myDeliveredMsgId);
    chat.mySeenMsgId        = maxV7(chat.mySeenMsgId,        s.mySeenMsgId);
    chat.unreadCount        = s.unreadCount; // server wins
  }
  storage.set("chatStatesToken", data.chatStatesNextUpdatedAfterMs);
  // devices / config: as before. Ignore data.messageStates.
}

// "" is "never moved"; UUIDv7 strings sort in time order.
const maxV7 = (a = "", b = "") => (a >= b ? a : b);
```

توکن را **بعد از** اعمال موفق `chatStates` در دیتابیس محلی ذخیره کنید؛ اگر اعمال نیمه‌کاره ماند، با توکن قبلی همان داده دوباره می‌آید.

---

## ۵. رفتار زنده (بین دو `IDENTIFY`)

`chatStates` فقط هنگام اتصال می‌آید. در طول اتصال این رویدادها همان وضعیت را به‌روز می‌کنند:

| رویداد دریافتی | به‌روزرسانی |
| --- | --- |
| `DIRECT_MESSAGE_DELIVERED_CONFIRM` `{ chatId, lastDeliveredMsgId }` | `peerDeliveredMsgId = max(…)` |
| `DIRECT_MESSAGE_SEEN` `{ chatId, lastSeenMsgId }` | `peerSeenMsgId = max(…)` |
| `DIRECT_MESSAGE_SEEN_SYNC` `{ chatId, lastSeenMsgId, deviceId }` | یکی از دستگاه‌های **خودم** دید: `mySeenMsgId = max(…)` و `unreadCount = 0`. اگر `deviceId` همین دستگاه است، نادیده بگیرید. |
| `DIRECT_MESSAGE_DELIVERED` (پیام جدید برای من) | `unreadCount += 1` به‌صورت محلی، مگر اینکه همان لحظه چت باز است و seen می‌فرستید |

نکته‌ها:

- **تیک ممکن است دو بار برسد.** همیشه با `max` اعمال کنید و تیک ِ غیرجلوتر را نادیده بگیرید.
- `unreadCount` به‌صورت زنده از سرور push نمی‌شود؛ بین دو اتصال آن را محلی نگه دارید و در `IDENTIFY_ACK` ِ بعدی با مقدار سرور جایگزین کنید.
- برای delivered رویداد companion (مثل `SEEN_SYNC`) وجود ندارد؛ `myDeliveredMsgId` ِ دستگاه‌های دیگر فقط از `IDENTIFY_ACK` می‌آید.

---

## ۶. ارسال ack ها (`DELIVERED_ACK` / `SEEN_ACK`)

شکل payload تغییری نکرده:

```json
{ "chatId": "…", "senderId": "<original sender userId>", "lastDeliveredMsgId": "<uuidv7>" }
{ "chatId": "…", "senderId": "<original sender userId>", "lastSeenMsgId": "<uuidv7>" }
```

- `senderId` و msgId باید UUIDv7 معتبر باشند؛ وگرنه `BAD_REQUEST`.
- همیشه **آخرین** پیامی را بفرستید که واقعاً رسیده / دیده شده، نه هر پیام را جدا. ack یک watermark است: «همه تا این id».
- echo (همان event روی همین socket) **همیشه** برمی‌گردد، حتی برای ack ِ تکراری.
- تیک برای فرستنده فقط وقتی فرستاده می‌شود که cursor ِ **حساب شما** (هر کدام از دستگاه‌هایتان) جلو برود. پس اگر موبایل قبلاً seen فرستاده و وب همان را دوباره بفرستد، فرستنده تیک تکراری نمی‌گیرد.
- **seen به معنی delivered نیست.** سرور از seen، delivered نمی‌سازد؛ اگر پیامی را دیدید و هنوز delivered نفرستاده‌اید، هر دو را بفرستید (اول delivered).
- `SEEN_ACK` که cursor ِ seen ِ شما را جلو ببرد، `unreadCount` ِ آن چت را در سرور **صفر** می‌کند. پس seen را فقط برای پیامی بفرستید که کاربر واقعاً روی صفحه دیده است.

---

## ۷. `messageId` ِ پایدار در ارسال دوباره

- اگر `DIRECT_MESSAGE_SEND` جواب نگرفت یا `INTERNAL_SERVER_ERROR` گرفت، **با همان `messageId` ِ کلاینت** دوباره بفرستید.
- در ۲۴ ساعت، سرور **همان** `messageId` و همان `timestamp` ِ سرور را در `DIRECT_MESSAGE_SEND_RESPONSE` برمی‌گرداند و پیام تکراری ساخته نمی‌شود.
- مشکل قبلی: در resend گاهی `messageId` ِ سرور عوض می‌شد و کلاینت دو id برای یک پیام داشت (یکی در پاسخ، یکی در sync/replay). این حل شده.
- اگر resend بعد از ۲۴ ساعت باشد، ممکن است `messageId` ِ تازه بگیرد؛ resend را در این بازه انجام دهید.

---

## ۸. مشکلاتی که حل شد

1. **تیک‌های از دست رفته در حالت آفلاین.** اگر وقتی طرف مقابل پیام شما را می‌دید آنلاین نبودید، تیک هیچ‌وقت به آن دستگاه نمی‌رسید. حالا `peerSeenMsgId` / `peerDeliveredMsgId` در اتصال بعدی می‌آید.
2. **همگام نبودن «خوانده شد» بین دستگاه‌های خودم.** دستگاهی که آفلاین بود نمی‌فهمید روی دستگاه دیگر چت خوانده شده. حالا `mySeenMsgId` و `unreadCount` می‌آیند.
3. **نبودن شمارنده‌ی خوانده‌نشده‌ی سرور.** حالا `unreadCount` برای هر چت از سرور می‌آید و بین دستگاه‌ها یکی است.
4. **بار سنگین در هر اتصال.** `messageStates` در هر اتصال همه‌ی چت‌ها را می‌فرستاد. `chatStates` با توکن delta فقط تغییرات را می‌فرستد.
5. **ابهام در معنی cursorها.** `messageStates` فقط یک جفت `lastSeenMsgId` / `lastDeliveredMsgId` داشت و از روی نامش معلوم نبود مال کدام طرف است. حالا `peer*` (طرف مقابل روی پیام‌های من) و `my*` (من روی پیام‌های طرف مقابل) جدا هستند.
6. **تیک تکراری از چند دستگاه.** ack ِ تکراری از دستگاه دوم دیگر تیک تکراری برای فرستنده نمی‌فرستد (در اکثر موارد؛ بخش ۹).
7. **`messageId` ِ ناپایدار در resend** (بخش ۷).

---

## ۹. محدودیت‌های شناخته‌شده (برای اینکه غافلگیر نشوید)

- **تیک ممکن است دو بار برسد** (مثلاً دو دستگاه هم‌زمان ack بفرستند). با `max` اعمال کنید.
- **`unreadCount` تقریبی است** و در موارد نادر ممکن است **کمتر** از واقعیت باشد (قطعی موقت سرویس، یا ارسال هم‌زمان از دو دستگاه فرستنده). بیشتر از واقعیت نمی‌شود. با اولین seen ِ کاربر در آن چت صفر و درست می‌شود.
- **`chatStates` ممکن است `[]` بیاید** وقتی سرویس در دسترس نیست (بخش ۳.۳). این «هیچ تغییری» است، نه «هیچ چتی».
- **resend بعد از ۲۴ ساعت** ممکن است `messageId` ِ تازه بگیرد.

---

## ۱۰. چک‌لیست پیاده‌سازی

- [ ] فیلد `chatStatesUpdatedAfterMs` به `IDENTIFY` اضافه شد (پیش‌فرض `0`).
- [ ] `chatStatesNextUpdatedAfterMs` بعد از اعمال موفق، ماندگار ذخیره می‌شود؛ در logout / تعویض حساب / پاک شدن دیتابیس به `0` برمی‌گردد.
- [ ] `chatStates` با `chatId` merge می‌شود؛ cursorها با `max`، `unreadCount` با جایگزینی.
- [ ] `""` به‌عنوان «بدون تیک» تفسیر می‌شود.
- [ ] `chatStates: []` باعث پاک شدن چت‌های محلی **نمی‌شود**.
- [ ] `DIRECT_MESSAGE_DELIVERED_CONFIRM`، `DIRECT_MESSAGE_SEEN` و `DIRECT_MESSAGE_SEEN_SYNC` یکنوا اعمال می‌شوند.
- [ ] badge ِ چت از `unreadCount` می‌آید.
- [ ] ack ها watermark هستند (آخرین پیام)، seen فقط برای پیام واقعاً دیده‌شده.
- [ ] resend با همان `messageId` ِ کلاینت.
- [ ] هیچ کدی به `messageStates` وابسته نیست.
