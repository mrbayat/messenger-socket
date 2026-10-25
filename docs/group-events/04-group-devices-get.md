# ۴. `group:devices:get`

خواندن لیست دستگاه‌های ثبت‌شدهٔ گروه، بعد از عوض شدن `deviceHash`.

قبلی: [03-group-devices-register.md](./03-group-devices-register.md) · بعدی: [05-group-keys-put.md](./05-group-keys-put.md)

| | |
|---|---|
| جهت | شما → سرور |
| پلتفرم | همهٔ اعضا (وب و موبایل) |
| هویت | session (`userId`) |
| Fence روی ورودی | ندارد |
| Live / نوشتن | هیچ‌کدام |

---

## چه می‌کند

آرایهٔ `{ userId, deviceId }` به‌علاوهٔ `deviceHash` فعلی را می‌دهد.
روستر کاربر نیست (`userIds` روی fence است). SKDM ندارد.

---

## کی صدا بزنید

فقط وقتی `deviceHash` روی fence / register-ack / mismatch با cache فرق دارد.
اگر برابر است، skip کنید.

Unregister روی این gateway نیست.

---

## ورودی

```json
{ "groupId": "<UUIDv7>" }
```

---

## موفقیت — `group:devices:get:ack`

```json
{
  "event": "group:devices:get:ack",
  "status": "success",
  "data": {
    "groupId": "<uuidv7>",
    "devices": [
      { "userId": "<uuidv7>", "deviceId": "<uuidv7>" }
    ],
    "deviceHash": "<64-char lowercase hex>"
  }
}
```

- `devices` هیچ‌وقت `null` نیست. `[]` یعنی هنوز هیچ دستگاهی ثبت نشده — موفقیت است، miss نیست.

**کار کلاینت:** `devices` و `deviceHash` را با هم ذخیره کنید.
diff با لیست قبلی: برای دستگاه‌های جدید SKDM بسازید و
[05-group-keys-put.md](./05-group-keys-put.md) (یا `distributions` روی send بعدی).

---

## خطاها

| ایونت | کار |
|---|---|
| `group:notfound` | عضو نیستید / گروه نیست. `[]` را miss نگیرید |
| `BAD_REQUEST` | `groupId` خراب |
| `INTERNAL_SERVER_ERROR` | بعداً retry |

---

## TypeScript

```ts
function maybeRefreshDevices(groupId: string, deviceHash: string) {
  if (cache.get(groupId)?.deviceHash === deviceHash) return;
  socket.emit("group:devices:get", { groupId });
}
```
