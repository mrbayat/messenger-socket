# ۳. `group:devices:register`

ثبت دستگاه **وب** در گروه تا `deviceHash` بقیه عوض شود و بتوانند برای شما SKDM بگذارند.

قبلی: [02-group-fence.md](./02-group-fence.md) · بعدی: [04-group-devices-get.md](./04-group-devices-get.md)

| | |
|---|---|
| جهت | شما → سرور |
| پلتفرم | **فقط `user.web`** |
| هویت | session (`userId` + `deviceId`) |
| Fence روی ورودی | ندارد |
| Live به دیگران | ندارد — بقیه در fence بعدی می‌فهمند |

---

## چه می‌کند

دستگاه این session را در `group_devices` upsert می‌کند و fence تازه را برمی‌گرداند
(همان شکل `group:fence:ack`).

موبایل (`user.mobile`) این را نباید بزند — قبل از GMS، `ACCESS_DENIED` می‌گیرد.
موبایل (و وب) از قبل با `group:fence` وارد `group_devices` می‌شوند؛ این ایونت
فقط upsert صریح وب می‌ماند.

---

## کی صدا بزنید

وقتی کلاینت وب یک گروه را باز می‌کند (مخصوصاً وب تازه‌لینک‌شده).
تکرار همان دستگاه موفق است (upsert).

---

## ورودی

```json
{ "groupId": "<UUIDv7>" }
```

---

## موفقیت — `group:devices:register:ack`

همان JSON که `group:fence:ack` دارد:

```json
{
  "event": "group:devices:register:ack",
  "status": "success",
  "data": {
    "groupId": "<uuidv7>",
    "epoch": 1,
    "participantHash": "<64 hex>",
    "deviceHash": "<64 hex>",
    "userIds": ["<uuidv7>"]
  }
}
```

**کار کلاینت:** cache fence را کامل جایگزین کنید.
اگر `deviceHash` عوض شد → `group:devices:get`.
منتظر ایونت «دستگاه اضافه شد» برای دیگران نباشید.

---

## خطاها

| ایونت | کار |
|---|---|
| `ACCESS_DENIED` | نقش موبایل. این emit را از موبایل حذف کنید |
| `group:notfound` | عضو نیستید / گروه نیست |
| `BAD_REQUEST` | `groupId` خراب |
| `INTERNAL_SERVER_ERROR` | بعداً retry |

---

## TypeScript

```ts
if (role === "user.web") {
  socket.emit("group:devices:register", { groupId });
}
```
