# ۱. خطاها و missهای گروه

قبل از پیاده‌سازی هر inbound، این چهار خانواده را در روتر `message` ثبت کنید.
بدون آن‌ها retry و UI عضو/غیرعضو غلط می‌شود.

خواندن بعدی: [02-group-fence.md](./02-group-fence.md)

---

## ۱. خطاهای عمومی (`status: "error"`)

شکل ثابت:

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

روی `data.code` سوییچ کنید. `message` عمومی است؛ خطای فیلد به فیلد نیست.

| `event` / `code` | معنی در گروه | کار کلاینت |
|---|---|---|
| `BAD_REQUEST` | payload خراب: `groupId` نامعتبر، TIMEUUID به‌جای v7، ciphertext خالی، دسته خالی/بزرگ‌تر از سقف، هدف edit که خودش ردیف کنترل است | همان payload را تکرار نکنید |
| `ACCESS_DENIED` | موبایل `group:devices:register` زده؛ یا delete/edit برای پیامی که مال شما نیست | register را از موبایل حذف کنید. در delete کل batch نوشته نشده — بدون idهای دیگران دوباره بزنید |
| `INTERNAL_SERVER_ERROR` | زیرساخت (gRPC و غیره) | بعداً retry |
| `NOT_FOUND` | نام ایونت inbound را اشتباه نوشته‌اید | نام را با جدول ۰۰ چک کنید |
| `rate_limit_exceeded` (کانال جدا، نه `message`) | زیاد صدا زده‌اید | `retry_after` ثانیه صبر کنید |

`ACCESS_DENIED` روی hide / clear / read / unread / list / keys:get **نمی‌آید**
(مگر نقش اشتباه روی register).

---

## ۲. `group:notfound` — `status: "success"`

گروه نیست، یا شما عضو فعال نیستید، یا GMS `group_state` ندارد.
این دو حالت روی سیم **قابل تشخیص نیستند**.

```json
{
  "event": "group:notfound",
  "status": "success",
  "data": { "groupId": "<uuidv7>" }
}
```

| ایونت‌هایی که این را می‌دهند | ایونت‌هایی که **نمی‌دهند** |
|---|---|
| `group:fence` | `group:delete:message` |
| `group:send:message` | `group:delete:message:me` |
| `group:edit:message` (نادر؛ معمولاً message-notfound) | `group:clear:chat` |
| `group:keys:put` | `group:read:mark` |
| `group:devices:register` | `group:unread:get` (گروه غایب از `items` است) |
| `group:devices:get` | `group:keys:get` (query غایب از `keys` است) |
| `group:messages:list` | |

**کار کلاینت:** این `groupId` را از لیست بردارید / چت را ببندید.
دوباره مثل یک عضو صدا نزنید.

---

## ۳. `group:fence:mismatch` — `status: "success"`

fenceی که فرستادید (`epoch` / `participantHash`) با GMS یکی نیست،
یا گروه از بین رفته.

از **send** و **edit** (با `clientMessageId`) و **keys:put** (بدون `clientMessageId`):

```json
{
  "event": "group:fence:mismatch",
  "status": "success",
  "data": {
    "groupId": "<uuidv7>",
    "clientMessageId": "<echo — فقط send/edit>",
    "epoch": 2,
    "participantHash": "<64 hex>",
    "deviceHash": "<64 hex>",
    "userIds": ["<uuidv7>"]
  }
}
```

**کار کلاینت:**

1. کل fence را در cache جایگزین کنید — **از جمله** `deviceHash`.
2. اگر `userIds` خالی است و `participantHash` خالی است: گروه رفته؛ retry نکنید.
3. وگرنه همان عمل را با fence تازه تکرار کنید. در send/edit همان `clientMessageId` را نگه دارید.
4. اگر `deviceHash` عوض شد، `group:devices:get` و در صورت نیاز `group:keys:put`.

خالی بودن `userIds` روی **ack موفق send** یعنی replay، نه gone.
Gone فقط همین mismatch با roster خالی است.

---

## ۴. `group:message:notfound` — `status: "success"`

هدف، پیام بدنه نیست (نیست / ردیف کنترل / در delete بعضی idها fail شده‌اند).

```json
{
  "event": "group:message:notfound",
  "status": "success",
  "data": {
    "groupId": "<uuidv7>",
    "targetMessageIds": ["<TIMEUUID>"]
  }
}
```

| منبع | معنی |
|---|---|
| `group:delete:message` | **به‌جای** ack موفقیت. `targetMessageIds` = آن‌هایی که حذف نشدند. هیچ receiveای نفرستید و آن‌ها را deleted نشان ندهید |
| `group:edit:message` | اصل پیام نیست. آرایه یک‌عضوی است |

Hide این ایونت را ندارد — حتی id نامعتبر را hide می‌کند.

---

## ۵. اشتباهات رایج

- `group:notfound` را مثل `status: "error"` نادیده گرفتن.
- `userIds: []` روی ack ارسال را «گروه حذف شد» دانستن.
- بعد از mismatch بدون عوض کردن cache دوباره فرستادن.
- منتظر DeviceEventStore برای این missها ماندن.
