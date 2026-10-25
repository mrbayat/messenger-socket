# ۵. `group:keys:put`

گذاشتن SKDM برای دستگاه‌های گیرنده، بدون ارسال پیام چت.

قبلی: [04-group-devices-get.md](./04-group-devices-get.md) · بعدی: [06-group-keys-get.md](./06-group-keys-get.md)

| | |
|---|---|
| جهت | شما → سرور |
| پلتفرم | همه |
| هویت | session (`userId` + `deviceId`) |
| Fence | بله — مثل send |
| Live به گیرنده‌ها | **ندارد** — آن‌ها `group:keys:get` می‌زنند |

---

## چه می‌کند

ردیف‌های SKDM را برای `(گیرنده، دستگاه، epoch)` upsert می‌کند.
پیام تایم‌لاین ساخته نمی‌شود. تکرار همان ردیف را overwrite می‌کند.

Fence-gated است: `epoch` + `participantHash` کش‌شده را بفرستید (نه `deviceHash`).

---

## کی صدا بزنید

بعد از `group:devices:get` وقتی دستگاه جدیدی در diff است.
دسته‌های ۱..۶۴. اگر بیشتر بود چند put بزنید.

می‌توانید SKDM را روی خود `group:send:message` هم در `distributions` بگذارید.
put برای وقتی است که پیامی برای ارسال ندارید ولی دستگاه جدید آمده.

---

## ورودی

```json
{
  "groupId": "<UUIDv7>",
  "epoch": 1,
  "participantHash": "<64-char hex>",
  "distributions": [
    {
      "recipientUserId": "<UUIDv7>",
      "recipientDeviceId": "<UUIDv7>",
      "skdm": "<standard base64>"
    }
  ]
}
```

- `distributions` اجباری است، ۱..۶۴.
- هر `skdm` باید decode شود و خالی نباشد.
- `ciphertext` و `clientMessageId` و `deviceHash` نفرستید.

---

## موفقیت — `group:keys:put:ack`

```json
{
  "event": "group:keys:put:ack",
  "status": "success",
  "data": {
    "groupId": "<uuidv7>",
    "epoch": 1,
    "written": 1
  }
}
```

`written` بعد از حذف تکراری per-device است؛ ممکن است از طول batch کمتر باشد.
گیرنده‌ها push نمی‌شوند.

---

## خطاها

| ایونت | کار |
|---|---|
| `group:fence:mismatch` | **بدون** `clientMessageId`. cache fence را عوض کنید و retry |
| `group:notfound` | گروه نیست |
| `BAD_REQUEST` | دسته خالی/بزرگ، hash/base64 خراب، epoch < 1 |
| `INTERNAL_SERVER_ERROR` | بعداً retry |

---

## TypeScript

```ts
socket.emit("group:keys:put", {
  groupId,
  epoch: fence.epoch,
  participantHash: fence.participantHash,
  distributions: newDevices.map((d) => ({
    recipientUserId: d.userId,
    recipientDeviceId: d.deviceId,
    skdm: skdmB64For(d),
  })),
});
```
