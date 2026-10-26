# ۲. `group:fence`

خواندن fence فعلی گروه تا بتوانید ارسال / ویرایش / توزیع کلید بسازید.

قبلی: [01-errors.md](./01-errors.md) · بعدی: [03-group-devices-register.md](./03-group-devices-register.md)

| | |
|---|---|
| جهت | شما → سرور |
| پلتفرم | همه (وب و موبایل) |
| هویت | session (`userId` + `deviceId` در gRPC؛ در JSON نیست) |
| Fence روی ورودی | ندارد |
| Live به دیگران | ندارد |

---

## چه می‌کند

GMS را می‌خواند: `epoch`، `participantHash`، `deviceHash`، `userIds` اعضای فعال.
لیست دستگاه برنمی‌گردد — فقط digest دستگاه‌ها.

هم‌زمان دستگاه همین session را بعد از چک عضویت در `group_devices`
upsert می‌کند؛ بنابراین `deviceHash` روی ack شما را هم شامل است.
موبایل هنوز نباید `group:devices:register` بزند — ورود به roster
دستگاه از همین `group:fence` کافی است.

بدون این cache، send و edit و put-keys یا `BAD_REQUEST` می‌شوند یا
`group:fence:mismatch`.

---

## کی صدا بزنید

- قبل از اولین send در آن گروه.
- بعد از `group:state:changed` که roster را عوض کند (`member_added` / `removed` / `left` / شما اضافه شدید).
- بعد از mismatch (payload خودش fence تازه است؛ این صدا اختیاری است).
- وقتی `deviceHash` کش‌شده را با ack جدید مقایسه می‌کنید.

---

## ورودی

```json
{ "groupId": "<UUIDv7>" }
```

فقط همین. `epoch` / hash / `userId` / `deviceId` نفرستید.

نامعتبر → `BAD_REQUEST`.

---

## موفقیت — `group:fence:ack`

```json
{
  "event": "group:fence:ack",
  "status": "success",
  "data": {
    "groupId": "<uuidv7>",
    "epoch": 1,
    "participantHash": "<64-char lowercase hex>",
    "deviceHash": "<64-char lowercase hex>",
    "userIds": ["<uuidv7>"]
  }
}
```

- `userIds` هیچ‌وقت `null` نیست (خالی = `[]`).
- هر دو hash همیشه کلید دارند (ممکن است رشتهٔ خالی باشند اگر digest خالی باشد).

**کار کلاینت:** هر چهار فیلد را برای آن `groupId` ذخیره کنید.
اگر `deviceHash` با مقدار قبلی یکی است، `group:devices:get` نزنید.
اگر فرق دارد → [04-group-devices-get.md](./04-group-devices-get.md).

---

## خطاها

| ایونت | کار |
|---|---|
| `group:notfound` | عضو نیستید / گروه نیست. retry به‌عنوان عضو نکنید |
| `BAD_REQUEST` | `groupId` خراب |
| `INTERNAL_SERVER_ERROR` | بعداً retry |

`group:fence:mismatch` از **خود fence** نمی‌آید (این یک read است).

---

## TypeScript

```ts
socket.emit("group:fence", { groupId });

function onFenceAck(data: {
  groupId: string;
  epoch: number;
  participantHash: string;
  deviceHash: string;
  userIds: string[];
}) {
  const prev = cache.get(data.groupId);
  cache.set(data.groupId, data);
  if (prev?.deviceHash !== data.deviceHash) {
    socket.emit("group:devices:get", { groupId: data.groupId });
  }
}
```
