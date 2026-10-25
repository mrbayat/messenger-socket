# ۱۴. `group:read:mark`

ثبت اینکه تا این `messageId` را خوانده‌اید. بج خودتان را صفر می‌کند — **رسید خواندن برای دیگران نیست**.

قبلی: [13-group-clear-chat.md](./13-group-clear-chat.md) · بعدی: [15-group-unread-get.md](./15-group-unread-get.md)

| | |
|---|---|
| جهت | شما → سرور |
| پلتفرم | همه |
| هویت | session (`userId`)؛ `deviceId` فقط روی sync |
| Fence | ندارد |
| پاسخ | **ack جدا ندارد.** اگر watermark جلو رفت: `group:read:mark:sync` |

---

## چه می‌کند

کف unread را جلو می‌برد. کهنه بودن id پذیرفته می‌شود و چیزی عوض نمی‌کند —
در آن حالت **هیچ syncای** نمی‌آید.

تعداد unread برنمی‌گردد → [15-group-unread-get.md](./15-group-unread-get.md).

---

## کی صدا بزنید

وقتی جدیدترین پیام رندرشده را دیدید.
برای صفر کردن بج بدون باز کردن تاریخچه می‌توانید `lastMessageId` از unread:get را بفرستید.

---

## ورودی

```json
{
  "groupId": "<UUIDv7>",
  "lastReadMessageId": "<TIMEUUID>"
}
```

هر دو اجباری. `lastReadMessageId` از نوع v1 است نه v7.

---

## موفقیت — `group:read:mark:sync`

فقط اگر id ارسالی همان watermark ذخیره‌شده شود
(یعنی این درخواست واقعاً جلو برد):

```json
{
  "event": "group:read:mark:sync",
  "status": "success",
  "data": {
    "groupId": "<uuidv7>",
    "lastReadMessageId": "<TIMEUUID>",
    "lastReadAtMs": 0,
    "deviceId": "<uuidv7>"
  }
}
```

به همهٔ sessionهای زندهٔ شما از جمله مبدأ.

| فیلد | معنی |
|---|---|
| `lastReadMessageId` | کف فعلی |
| `lastReadAtMs` | زمان **ارسال آن پیام**، نه زمان خواندن شما |
| `deviceId` | دستگاهی که mark زده |

**کار کلاینت:** بج آن گروه را صفر کنید.
اگر `deviceId` مال شماست، همان درخواست خودتان است.
اگر چیزی نیامد، submission کهنه بوده — sync را timeout-as-error نگیرید.

اعضای دیگر چیزی نمی‌گیرند.

---

## خطاها

| ایونت | کار |
|---|---|
| `BAD_REQUEST` | فیلد خالی / نوع id غلط |
| `INTERNAL_SERVER_ERROR` | بعداً retry |

`ACCESS_DENIED` / notfound / mismatch ندارد. تکرار فقط جلو می‌برد.

---

## TypeScript

```ts
socket.emit("group:read:mark", { groupId, lastReadMessageId });

function onReadSync(data: { groupId: string; lastReadMessageId: string; deviceId: string }) {
  setBadge(data.groupId, 0);
}
```
