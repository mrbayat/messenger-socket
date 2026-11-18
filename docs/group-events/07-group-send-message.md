# ۷. `group:send:message`

persist یک ciphertext گروهی و پخش زنده به اعضای آنلاین.

قبلی: [06-group-keys-get.md](./06-group-keys-get.md) · بعدی: [08-group-receive-message.md](./08-group-receive-message.md)

| | |
|---|---|
| جهت | شما → سرور |
| پلتفرم | همه |
| هویت | session (`userId` + `deviceId`) |
| Fence | بله — `epoch` + `participantHash` |
| Live | `group:receive:message` به `userIds` (اگر خالی نباشد) |

---

## چه می‌کند

یک ردیف بدنه (`messageType` 1) در GMS می‌نویسد.
بعد از persist تازه، gateway به هر user در `userIds` (از جمله خودتان)
`group:receive:message` می‌فرستد.

اگر همان `(groupId, device, clientMessageId)` قبلاً نوشته شده باشد،
GMS همان `messageId` را برمی‌گرداند و `userIds: []` — live دوم ندارد.
این resend است، نه حذف گروه.

ویرایش = `group:edit:message`. حذف برای همه = `group:delete:message`.

---

## کی صدا بزنید

بعد از داشتن fence کش‌شده. `deviceHash` را روی این ایونت نفرستید.

---

## ورودی

```json
{
  "groupId": "<UUIDv7>",
  "clientMessageId": "<1..128 chars>",
  "epoch": 1,
  "participantHash": "<64-char hex>",
  "ciphertext": "<standard base64, non-empty>",
  "distributions": [
    {
      "recipientUserId": "<UUIDv7>",
      "recipientDeviceId": "<UUIDv7>",
      "skdm": "<standard base64>"
    }
  ]
}
```

| فیلد | اجباری | نکته |
|---|---|---|
| `groupId` | بله | UUIDv7 |
| `clientMessageId` | بله | شما می‌سازید؛ برای retry همان را نگه دارید |
| `epoch` | بله | `>= 1` از fence |
| `participantHash` | بله | hex، دقیقاً ۳۲ بایت decode |
| `ciphertext` | بله | standard base64، بعد از decode خالی نباشد |
| `distributions` | نه | حداکثر ۶۴؛ برای دستگاه‌هایی که هنوز SKDM ندارند |

`userId` / `deviceId` / `deviceHash` نفرستید.

---

## موفقیت — `group:send:message:ack`

فقط به سوکت مبدأ:

```json
{
  "event": "group:send:message:ack",
  "status": "success",
  "data": {
    "groupId": "<uuidv7>",
    "messageId": "<TIMEUUID>",
    "clientMessageId": "<echo>",
    "sentAtMs": 0,
    "epoch": 1,
    "userIds": ["<uuidv7>"],
    "revision": 0
  }
}
```

- `messageId` را به‌عنوان id پایدار پیام نگه دارید (هدف edit/delete/hide).
- `userIds` هیچ‌وقت `null` نیست. `[]` = replay؛ گروه نرفته.
- خطای route زنده ack را خراب نمی‌کند.

بعد از persist تازه، خودتان ممکن است `group:receive:message` هم بگیرید.
روی `messageId` dedupe کنید. جزئیات: [08-group-receive-message.md](./08-group-receive-message.md).

اعضای آفلاین live نمی‌گیرند — با list می‌آیند.

---

## خطاها

| ایونت | کار |
|---|---|
| `group:fence:mismatch` | fence تازه (با `clientMessageId` و `deviceHash`). cache را عوض کنید؛ اگر roster خالی نبود با همان `clientMessageId` retry |
| `group:notfound` | گروه نیست / `group_state` نیست |
| `BAD_REQUEST` | فیلد خراب، ciphertext خالی، distributions زیاد |
| `INTERNAL_SERVER_ERROR` | بعداً retry؛ اگر persist شده باشد همان `clientMessageId` ایمن است |

---

## TypeScript

```ts
const clientMessageId = crypto.randomUUID();
socket.emit("group:send:message", {
  groupId,
  clientMessageId,
  epoch: fence.epoch,
  participantHash: fence.participantHash,
  ciphertext,
});

function onSendAck(data: { messageId: string; clientMessageId: string; sentAtMs: number; userIds: string[] }) {
  confirmOptimistic(data.clientMessageId, data.messageId);
  // userIds.length === 0 → replay؛ receive دوم نیاید
}
```
