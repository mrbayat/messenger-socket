# ۶. `group:keys:get`

خواندن SKDM برای **همین دستگاه session** وقتی ciphertext دارید ولی زنجیرهٔ فرستنده را ندارید.

قبلی: [05-group-keys-put.md](./05-group-keys-put.md) · بعدی: [07-group-send-message.md](./07-group-send-message.md)

| | |
|---|---|
| جهت | شما → سرور |
| پلتفرم | همه |
| هویت | session (دستگاه گیرنده = دستگاه سوکت) |
| عضویت / fence | GMS چک نمی‌کند |
| Live | ندارد |

---

## چه می‌کند

نگاه نقطه به نقطه: برای هر query اگر ردیفی برای **این دستگاه** باشد برمی‌گردد.
Miss در آرایه نیست؛ `group:notfound` هم نیست.

---

## کی صدا بزنید

وقتی `group:receive:message` یا یک آیتم list را می‌خواهید decrypt کنید و
`(groupId, senderDeviceId, epoch)` را locally ندارید.

دستگاه جدید / آفلاین هنگام put معمولاً miss می‌شود — retry به‌عنوان notfound نکنید.

---

## ورودی

```json
{
  "queries": [
    {
      "groupId": "<UUIDv7>",
      "senderDeviceId": "<UUIDv7>",
      "epoch": 1
    }
  ]
}
```

`queries` اجباری، ۱..۶۴. هر `epoch` باید `>= 1` باشد.

---

## موفقیت — `group:keys:get:ack`

```json
{
  "event": "group:keys:get:ack",
  "status": "success",
  "data": {
    "keys": [
      {
        "groupId": "<uuidv7>",
        "senderDeviceId": "<uuidv7>",
        "epoch": 1,
        "senderUserId": "<uuid or empty>",
        "skdm": "<standard base64>"
      }
    ]
  }
}
```

- فقط hitها، به ترتیب query.
- `keys` هیچ‌وقت `null` نیست. `[]` موفقیت عادی است.
- query بدون ردیف **حذف شده** — یعنی برای این دستگاه چیزی نیست.

---

## خطاها

| ایونت | کار |
|---|---|
| `BAD_REQUEST` | دسته خالی/بزرگ، id/epoch خراب |
| `INTERNAL_SERVER_ERROR` | بعداً retry |

`group:notfound` و `group:fence:mismatch` از این ایونت **نمی‌آیند**.

---

## TypeScript

```ts
socket.emit("group:keys:get", {
  queries: [{ groupId, senderDeviceId, epoch }],
});

function onKeysAck(data: { keys: Array<{ senderDeviceId: string; epoch: number; skdm: string }> }) {
  for (const k of data.keys) saveSkdm(k);
  // queryهایی که در keys نیستند = برای این دستگاه ردیف نیست
}
```
