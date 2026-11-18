# ۹. `group:messages:list`

صفحهٔ تاریخچه، جدیدترین اول. مسیر آفلاین و باز کردن چت.

قبلی: [08-group-receive-message.md](./08-group-receive-message.md) · بعدی: [10-group-edit-message.md](./10-group-edit-message.md)

| | |
|---|---|
| جهت | شما → سرور |
| پلتفرم | همه |
| هویت | session (`userId`) |
| نوشتن / live | هیچ‌کدام — فقط سوکت صدا‌زننده |

---

## چه می‌کند

یک صفحه ردیف خام برمی‌گرداند (بدنه / حذف / ویرایش) بعد از فیلتر GMS:
زمان join، clear شخصی، hide شخصی، delete-for-everyone.

Watermark خوانده‌شده (MarkGroupRead روی join/leave) ردیف‌ها را مخفی نمی‌کند؛ فقط بج unread را جابه‌جا می‌کند.

---

## کی صدا بزنید

- باز کردن گروه: صفحهٔ اول (`beforeMessageId` خالی).
- اسکرول به بالا: تا وقتی `hasMore`، با `beforeMessageId` = آخرین `messageId` همین صفحه.
- بعد از reconnect اگر چت باز است (به‌جای انتظار receive از‌دست‌رفته).

---

## ورودی

```json
{
  "groupId": "<UUIDv7>",
  "beforeMessageId": "<TIMEUUID>",
  "limit": 0
}
```

| فیلد | اجباری | نکته |
|---|---|---|
| `groupId` | بله | UUIDv7 |
| `beforeMessageId` | نه | خالی / حذف = صفحهٔ اول. اگر هست باید TIMEUUID باشد نه UUIDv7 |
| `limit` | نه | `0` یا حذف = پیش‌فرض سرور (معمولاً ۱۰۰). غیرصفر باید ۱..همان سقف باشد |

`userId` نفرستید.

---

## موفقیت — `group:messages:list:ack`

```json
{
  "event": "group:messages:list:ack",
  "status": "success",
  "data": {
    "groupId": "<uuidv7>",
    "items": [
      {
        "messageId": "<TIMEUUID>",
        "sentAtMs": 0,
        "messageType": 1,
        "senderUserId": "<uuidv7>",
        "senderDeviceId": "<uuidv7>",
        "epoch": 1,
        "ciphertext": "<standard base64>",
        "targetMessageId": "",
        "revision": 0
      }
    ],
    "hasMore": false
  }
}
```

- `items` هیچ‌وقت `null` نیست.
- `messageType`: `1` بدنه، `2` حذف، `3` ویرایش — همان قانون receive.
- `ciphertext` روی type 2 خالی است.
- `revision`: روی بدنه `0`؛ روی edit/delete برابر `target.revision+1` (ردیف‌های قدیمی بدون مقدار هم `0`).

صفحه را با همان رندرر receive اعمال کنید، بعد اگر `hasMore` دوباره بزنید.

---

## خطاها

| ایونت | کار |
|---|---|
| `group:notfound` | گروه نیست یا عضو نیستید. چت را ببندید |
| `BAD_REQUEST` | cursor از نوع v7، `limit` خارج از بازه، `groupId` خراب |
| `INTERNAL_SERVER_ERROR` | بعداً retry |

`ACCESS_DENIED` ندارد.

---

## TypeScript

```ts
socket.emit("group:messages:list", { groupId, limit: 50 });

function onListAck(data: { items: ListItem[]; hasMore: boolean }) {
  for (const item of data.items) applyTimelineRow(item);
  if (data.hasMore) {
    socket.emit("group:messages:list", {
      groupId,
      beforeMessageId: data.items[data.items.length - 1].messageId,
      limit: 50,
    });
  }
}
```
