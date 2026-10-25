# ۱۲. `group:delete:message:me`

حذف برای **من**: تا ۳۰ پیام فقط برای این کاربر مخفی می‌شود.

قبلی: [11-group-delete-message.md](./11-group-delete-message.md) · بعدی: [13-group-clear-chat.md](./13-group-clear-chat.md)

| | |
|---|---|
| جهت | شما → سرور |
| پلتفرم | همه |
| هویت | session (`userId`) |
| Fence / مالک | ندارد |
| Live | همان ack به **همهٔ sessionهای زندهٔ شما** |

---

## چه می‌کند

ردیف hide شخصی می‌نویسد. پیام برای بقیه می‌ماند.
id نامعتبر / مال دیگران / ردیف کنترل هم hide می‌شود —
`ACCESS_DENIED` و `group:message:notfound` ندارد.

اگر کاربر «برای همه حذف کن» می‌خواهد، این ایونت نیست
→ [11-group-delete-message.md](./11-group-delete-message.md).

---

## ورودی

همان شکل delete-everyone:

```json
{
  "groupId": "<UUIDv7>",
  "targetMessageIds": ["<TIMEUUID>", "..."]
}
```

TIMEUUID، dedupe، ۱..۳۰. Fence نفرستید.

---

## موفقیت — `group:delete:message:me:ack`

به هر سوکت زندهٔ شما (از جمله مبدأ). `EmitLocal` جدا نیست.

```json
{
  "event": "group:delete:message:me:ack",
  "status": "success",
  "data": {
    "groupId": "<uuidv7>",
    "targetMessageIds": ["<TIMEUUID>"],
    "deviceId": "<uuidv7>"
  }
}
```

- `deviceId` دستگاهی است که hide را زده. با session خودتان مقایسه کنید تا درخواست خودتان را بشناسید.
- بقیهٔ دستگاه‌هایتان باید همان idها را locally مخفی کنند.
- اعضای دیگر این را نمی‌گیرند.

تکرار ایمن است.

---

## خطاها

| ایونت | کار |
|---|---|
| `BAD_REQUEST` | دسته خالی/>۳۰ یا id خراب |
| `INTERNAL_SERVER_ERROR` | بعداً retry |

`group:notfound` / mismatch / message-notfound / `ACCESS_DENIED` ندارد.

---

## TypeScript

```ts
socket.emit("group:delete:message:me", { groupId, targetMessageIds });

function onHideAck(data: { targetMessageIds: string[]; deviceId: string }) {
  for (const id of data.targetMessageIds) hideLocally(id);
  // if (data.deviceId === myDeviceId) این درخواست خودتان است
}
```
