# ۱۷. حضور آنلاین گروه (`group:chat:join` / `leave` / online / presence)

این فایل قرارداد **شمارندهٔ آنلاین اعضای گروه** است — شبیه `CHAT_JOIN` /
`CHAT_LEAVE` برای دایرکت، ولی برای گروه.

| ایونت | جهت | نقش |
|---|---|---|
| `group:chat:join` | شما → سرور | باز کردن اسکوپ حضور گروه (subscribe) |
| `group:chat:leave` | شما → سرور | بستن اسکوپ حضور گروه (unsubscribe) |
| `group:members:online` | سرور → شما | اسنپ‌شات اولیهٔ تعداد آنلاین (بعد از join) |
| `group:presence:update` | سرور → شما | دلتای زنده: کسی ONLINE / OFFLINE شد |

**هیچ join/leave ackای وجود ندارد.** موفقیت را از side-effectها بفهمید
(`group:members:online` یا بعداً `group:presence:update`).

قبلی: [16-group-state-changed.md](./16-group-state-changed.md) · فهرست: [00-overview.md](./00-overview.md)

---

## مدل ذهنی کلاینت

برای هر `groupId` که صفحهٔ چت گروه باز است، یک شمارنده نگه دارید:

```ts
onlineCountByGroup: Map<groupId, number>  // پیش‌فرض ۰
```

| منبع | کار روی شمارنده |
|---|---|
| `group:members:online` | **جایگزین** کن: `onlineCount = data.onlineCount` |
| `group:presence:update` با `ONLINE` | **+۱** |
| `group:presence:update` با `OFFLINE` | **−۱** (کمتر از ۰ نروید) |
| `group:chat:leave` / بستن صفحه | شمارنده را پاک کنید یا ۰ کنید؛ دیگر دلتا نگیرید |

شمارنده فقط اعضای **دیگر** را نشان می‌دهد (خودتان داخلش نیستید).

---

## جریان پیشنهادی UI

```
باز شدن صفحهٔ گروه
  → emit group:chat:join { groupId }
  → (اختیاری) group:members:online می‌آید → شمارنده را set کنید
  → از این به بعد group:presence:update برای همان groupId را اعمال کنید

بستن صفحهٔ گروه / رفتن به لیست چت
  → emit group:chat:leave { groupId }
  → دیگر group:presence:update آن گروه را روی UI ننویسید
```

مثل دایرکت: تا وقتی join نزده‌اید، live update گروه نمی‌گیرید.
بعد از leave هم نباید انتظار دلتا داشته باشید.

---

## ۱. `group:chat:join`

| | |
|---|---|
| جهت | شما → سرور |
| پلتفرم | همه |
| هویت | session (`userId`؛ در JSON نیست) |
| Ack | **ندارد** |
| Live به دیگران | ندارد (فقط subscribe شما) |

### ورودی

```json
{ "groupId": "<UUIDv7>" }
```

```ts
socket.emit("group:chat:join", { groupId });
```

فقط همین. `userId` / `deviceId` نفرستید.

### بعد از join چه می‌شود؟

اگر عضو فعال باشید و **last-seen شما باز** باشد (visibility ≠ nobody):

1. سرور شما را برای حضور آن گروه subscribe می‌کند.
2. ممکن است اسنپ‌شات `group:members:online` برسد (فقط اگر کسی آنلاین باشد).

اگر last-seen بسته باشد: join روی سیم قبول می‌شود ولی **نه subscribe و نه اسنپ‌شات**.

### خطا / miss

| فریم | معنی | کار کلاینت |
|---|---|---|
| `group:notfound` `{ groupId }` (`status: success`) | گروه نیست یا عضو فعال نیستید | UI غیرعضو؛ join را تکرار نکنید |
| `BAD_REQUEST` | `groupId` نامعتبر | payload را درست کنید |
| `INTERNAL_SERVER_ERROR` | خطا زیرساخت | بعداً retry |

Missing session → silent noop (چیزی روی سیم نمی‌آید).

---

## ۲. `group:members:online` (اسنپ‌شات بعد از join)

| | |
|---|---|
| جهت | سرور → شما (فقط سوکت همین session) |
| کی می‌آید | async بعد از `group:chat:join` موفق با last-seen باز |
| کی **نمی‌آید** | `onlineCount === 0`؛ last-seen بسته؛ miss عضویت |

روی کانال `message`:

```json
{
  "event": "group:members:online",
  "status": "success",
  "data": {
    "groupId": "<uuidv7>",
    "onlineCount": 7
  }
}
```

- `onlineCount` ≥ ۱ همیشه (صفر emit نمی‌شود).
- فقط اعضای دیگر که برای شما از نظر privacy آنلاین دیده می‌شوند.
- **جایگزین کامل** شمارنده است، نه + روی مقدار قبلی.

```ts
case "group:members:online": {
  onlineCountByGroup.set(data.groupId, data.onlineCount);
  break;
}
```

اگر بعد از join هیچ `group:members:online` نیامد → شمارنده را ۰ فرض کنید
(یا همان ۰ قبلی را نگه دارید). این حالت عادی است وقتی کسی آنلاین نیست.

---

## ۳. `group:presence:update` (دلتای زنده)

| | |
|---|---|
| جهت | سرور → شما (همهٔ دستگاه‌های کاربرانی که آن گروه را join کرده‌اند) |
| کی می‌آید | وقتی عضوی ONLINE / OFFLINE شود و شما برای آن گروه subscribe باشید |
| با join فرق دارد | این اسنپ‌شات نیست؛ فقط +۱ / −۱ |

```json
{
  "event": "group:presence:update",
  "status": "success",
  "data": {
    "groupId": "<uuidv7>",
    "status": "ONLINE"
  }
}
```

`status` فقط دو مقدار دارد:

| `status` | معنی برای شمارنده |
|---|---|
| `"ONLINE"` | یک عضو دیگر آنلاین شد → `onlineCount + 1` |
| `"OFFLINE"` | یک عضو دیگر آفلاین شد → `onlineCount - 1` (کف: ۰) |

```ts
case "group:presence:update": {
  const cur = onlineCountByGroup.get(data.groupId) ?? 0;
  if (data.status === "ONLINE") {
    onlineCountByGroup.set(data.groupId, cur + 1);
  } else if (data.status === "OFFLINE") {
    onlineCountByGroup.set(data.groupId, Math.max(0, cur - 1));
  }
  break;
}
```

نکات:

- `userId` عضو تغییریافته روی سیم نیست — فقط اثر روی شمارنده.
- خودتان از recipients حذف شده‌اید؛ برای حضور خودتان این فریم نمی‌آید.
- اگر برای گروهی leave کرده‌اید ولی فریم دیررس آمد، نادیده بگیرید
  (فقط وقتی صفحهٔ آن گروه باز / join فعال است اعمال کنید).

این ایونت را با `PRESENCE_UPDATE` دایرکت اشتباه نگیرید؛ آن برای چت ۱:۱ است.

---

## ۴. `group:chat:leave`

| | |
|---|---|
| جهت | شما → سرور |
| پلتفرم | همه |
| Ack | **ندارد** |
| Side effect | unsubscribe حضور گروه (اگر last-seen باز باشد) |

### ورودی

```json
{ "groupId": "<UUIDv7>" }
```

```ts
socket.emit("group:chat:leave", { groupId });
```

همان شکل join. بعد از leave:

- شمارندهٔ لوکال آن `groupId` را پاک/۰ کنید.
- دیگر `group:presence:update` آن گروه را روی UI ننویسید.

Miss / خطا مثل join: `group:notfound` / `BAD_REQUEST` / `INTERNAL_SERVER_ERROR`.

---

## چک‌لیست پیاده‌سازی

1. در روتر `message` این دو case را اضافه کنید:
   - `group:members:online`
   - `group:presence:update`
2. روی باز شدن چت گروه → `group:chat:join`.
3. روی بستن چت گروه → `group:chat:leave` + پاک کردن شمارنده.
4. اسنپ‌شات را **set** کنید؛ دلتا را **+/-** کنید؛ هرگز دلتا را جای اسنپ‌شات نگذارید.
5. اگر join زدید و اسنپ‌شات نیامد → UI را ۰ نشان دهید (نه loading ابدی).
6. `groupId` همیشه UUIDv7؛ هویت در payload نیست.

---

## جدول سریع تفاوت دو فریم سرور

| | `group:members:online` | `group:presence:update` |
|---|---|---|
| بعد از | `group:chat:join` | تغییر ONLINE/OFFLINE یک عضو |
| مخاطب | فقط سوکت شما | همهٔ viewers همان گروه |
| `data` | `{ groupId, onlineCount }` | `{ groupId, status }` |
| اثر روی شمارنده | = `onlineCount` | +1 یا −1 |
| اگر صفر / هیچ‌کس | اصلاً نمی‌آید | فقط وقتی واقعاً تغییر باشد |
