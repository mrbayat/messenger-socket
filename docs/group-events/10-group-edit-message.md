# ۱۰. `group:edit:message`

جایگزین کردن ciphertext یکی از **پیام‌های خودتان**. یک پیام در هر صدا.

قبلی: [09-group-messages-list.md](./09-group-messages-list.md) · بعدی: [11-group-delete-message.md](./11-group-delete-message.md)

| | |
|---|---|
| جهت | شما → سرور |
| پلتفرم | همه |
| هویت | session (`userId` + `deviceId`) |
| Fence | بله — مثل send |
| Live | `group:receive:message` با `messageType` 3 |

---

## چه می‌کند

یک ردیف EDIT به اصل اشاره می‌کند. بدنهٔ اصلی دست نمی‌خورد.
دستگاه دیگر همان کاربر اجازه دارد (مالک = user نه device).

`targetMessageId` باید `messageId` **بدنه** باشد (از send-ack)، نه id یک edit/delete قبلی.
هدف کنترل-ردیف → `BAD_REQUEST`.

---

## ورودی

```json
{
  "groupId": "<UUIDv7>",
  "targetMessageId": "<TIMEUUID of original body>",
  "clientMessageId": "<1..128>",
  "epoch": 1,
  "participantHash": "<64 hex chars>",
  "ciphertext": "<standard base64, non-empty>",
  "distributions": []
}
```

قوانین `ciphertext` / `distributions` / fence همان send است.
`distributions` اختیاری، حداکثر ۶۴.

`clientMessageId` جدا از send بسازید. تکرار همان id به‌عنوان مالک ایمن است
(همان `messageId`، fence skip). id جدید = ردیف EDIT جدید.

---

## موفقیت — `group:edit:message:ack`

به سوکت مبدأ:

```json
{
  "event": "group:edit:message:ack",
  "status": "success",
  "data": {
    "groupId": "<uuidv7>",
    "messageId": "<EDIT TIMEUUID>",
    "clientMessageId": "<echo>",
    "sentAtMs": 0,
    "epoch": 1,
    "targetMessageId": "<canonical original TIMEUUID>",
    "userIds": ["<uuidv7>"],
    "revision": 1
  }
}
```

- id پایدار UI همان `targetMessageId` است. `messageId` = ردیف edit (برای dedupe receive).
- `revision` = `target.revision+1`.
- `userIds: []` = replay؛ live دوم ندارد.

Receive type 3 را هم ممکن است بگیرید — [08-group-receive-message.md](./08-group-receive-message.md).

---

## خطاها

| ایونت | کار |
|---|---|
| `group:fence:mismatch` | مثل send (با `clientMessageId`). cache و retry |
| `group:message:notfound` `{ targetMessageIds: [id] }` | اصل نیست |
| `ACCESS_DENIED` | پیام مال شما نیست |
| `group:notfound` | نادر؛ معمولاً message-notfound |
| `BAD_REQUEST` | ciphertext خالی، هدف edit/delete، فیلد خراب |
| `INTERNAL_SERVER_ERROR` | بعداً retry با همان `clientMessageId` |

---

## TypeScript

```ts
socket.emit("group:edit:message", {
  groupId,
  targetMessageId: original.messageId,
  clientMessageId: crypto.randomUUID(),
  epoch: fence.epoch,
  participantHash: fence.participantHash,
  ciphertext: newCipherB64,
});
```
