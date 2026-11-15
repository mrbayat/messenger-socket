# ۱۳. `group:clear:chat`

پاک کردن چت برای **من**: یک watermark شخصی؛ پیام‌های قدیمی‌تر برای شما دیده نمی‌شوند.

قبلی: [12-group-delete-message-me.md](./12-group-delete-message-me.md) · بعدی: [15-group-unread-get.md](./15-group-unread-get.md)

| | |
|---|---|
| جهت | شما → سرور |
| پلتفرم | همه |
| هویت | session (`userId`) |
| Fence / مالک / وجود گروه | ندارد |
| Live | همان ack به همهٔ sessionهای زندهٔ شما |

---

## چه می‌کند

سرور یک TIMEUUID می‌سازد و به‌عنوان برش forward-only ذخیره می‌کند.
هر پیام با `messageId <= clearedBefore` برای شما مخفی است؛ بعدی‌ها می‌مانند.

گروه را حذف نمی‌کند، hide تکی نیست، delete-everyone نیست.

تکرار فقط برش را جلو می‌برد (برش کهنه‌تر روی نو نوشته نمی‌شود).

---

## ورودی

```json
{ "groupId": "<UUIDv7>" }
```

بدون id پیام و بدون fence.

---

## موفقیت — `group:clear:chat:ack`

به هر سوکت زندهٔ شما (از جمله مبدأ):

```json
{
  "event": "group:clear:chat:ack",
  "status": "success",
  "data": {
    "groupId": "<uuidv7>",
    "clearedBefore": "<TIMEUUID>",
    "clearedAtMs": 0,
    "deviceId": "<uuidv7>"
  }
}
```

**کار کلاینت:** تاریخچهٔ local با `messageId <= clearedBefore` را دور بریزید.
پیام‌های بعد از برش و receiveهای بعدی را نگه دارید.
`deviceId` = دستگاهی که clear زده.

اعضای دیگر عوض نمی‌شوند.

---

## خطاها

| ایونت | کار |
|---|---|
| `BAD_REQUEST` | `groupId` خراب / نیست |
| `INTERNAL_SERVER_ERROR` | بعداً retry |

`ACCESS_DENIED` / `group:notfound` / message-notfound / mismatch ندارد.
حتی `groupId` ناشناخته هم watermark ذخیره می‌کند و ack می‌دهد.

---

## TypeScript

```ts
socket.emit("group:clear:chat", { groupId });

function onClearAck(data: { clearedBefore: string; deviceId: string }) {
  dropLocalHistoryUpTo(data.clearedBefore);
}
```
