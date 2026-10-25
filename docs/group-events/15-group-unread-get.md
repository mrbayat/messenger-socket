# ۱۵. `group:unread:get`

خواندن بج گروه‌هایی که **خودتان نام می‌برید**. چیزی نوشته نمی‌شود.

قبلی: [14-group-read-mark.md](./14-group-read-mark.md) · بعدی: [16-group-state-changed.md](./16-group-state-changed.md)

| | |
|---|---|
| جهت | شما → سرور |
| پلتفرم | همه |
| هویت | session (`userId`) |
| Live | ندارد — فقط سوکت صدا‌زننده |

---

## چه می‌کند

برای هر `groupId` که عضو فعالش باشید یک آیتم می‌دهد.
گروهی که نیستید / وجود ندارد از `items` **حذف** می‌شود (نه notfound).
عمداً enumerate نمی‌شود.

---

## کی صدا بزنید

گروه‌های روی صفحه (لیست چت)، حداکثر N تا. N پیش‌فرض **۳۰**
(`group_messaging.max_unread_groups`). تکراری‌ها حذف می‌شوند.

بعد از reconnect و وقتی لیست را نشان می‌دهید.

---

## ورودی

```json
{
  "groupIds": ["<uuidv7>", "..."]
}
```

۱ تا N تا UUIDv7 متمایز. `userId` نفرستید.

---

## موفقیت — `group:unread:get:ack`

```json
{
  "event": "group:unread:get:ack",
  "status": "success",
  "data": {
    "items": [
      {
        "groupId": "<uuidv7>",
        "unreadCount": 7,
        "capped": false,
        "lastReadMessageId": "<TIMEUUID or empty>",
        "lastMessageId": "<TIMEUUID or empty>"
      }
    ]
  }
}
```

| فیلد | معنی |
|---|---|
| `unreadCount` | تعداد |
| `capped` | `true` → واقعی ممکن است بیشتر باشد. UI: `N+` |
| `lastReadMessageId` | خالی = هنوز mark نزده‌اید |
| `lastMessageId` | جدیدترین ردیف گروه (بدنه یا کنترل). خالی = گروهی بدون پیام. برای `group:read:mark` بدون list |

- `items` هیچ‌وقت `null` نیست.
- گروه درخواستی که در `items` نیست = بدون بج؛ دیگر نپرسید.

دیگران و بقیهٔ دستگاه‌ها push نمی‌شوند.

---

## خطاها

| ایونت | کار |
|---|---|
| `BAD_REQUEST` | لیست خالی، بیشتر از N، id غیر v7 |
| `INTERNAL_SERVER_ERROR` | بعداً retry |

`group:notfound` / `ACCESS_DENIED` ندارد.

---

## TypeScript

```ts
socket.emit("group:unread:get", { groupIds: visibleGroupIds });

function onUnreadAck(data: { items: UnreadItem[] }) {
  const seen = new Set(data.items.map((i) => i.groupId));
  for (const it of data.items) {
    setBadge(it.groupId, it.capped ? `${it.unreadCount}+` : it.unreadCount);
  }
  for (const id of visibleGroupIds) {
    if (!seen.has(id)) {
      setBadge(id, 0);
      stopAsking(id);
    }
  }
}
```
