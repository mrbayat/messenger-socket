# ۱۱. `group:delete:message`

حذف برای **همه** تا ۳۰ تا از پیام‌های **خودتان**. گروه را حذف نمی‌کند.

قبلی: [10-group-edit-message.md](./10-group-edit-message.md) · بعدی: [12-group-delete-message-me.md](./12-group-delete-message-me.md)

| | |
|---|---|
| جهت | شما → سرور |
| پلتفرم | همه |
| هویت | session (`userId` + `deviceId`) |
| Fence | **ندارد** |
| Live | یک `group:receive:message` type 2 per هدف، فقط اگر همه OK و `userIds` خالی نباشد |

---

## چه می‌کند

برای هر id بدنه یک ردیف DELETE می‌نویسد. اگر حتی یکی مال شما نباشد،
GMS **هیچ‌چیز** نمی‌نویسد و `ACCESS_DENIED` است.

اگر بعضی idها نباشند / بدنه نباشند: به‌جای ack، `group:message:notfound`
(idهای fail). ممکن است GMS بعضی ردیف را نوشته باشد ولی gateway receive نمی‌فرستد.
آن‌ها را deleted نشان ندهید تا list بعدی.

Hide شخصی = [12-group-delete-message-me.md](./12-group-delete-message-me.md).

---

## ورودی

```json
{
  "groupId": "<UUIDv7>",
  "targetMessageIds": ["<TIMEUUID>", "..."]
}
```

- هر id = `messageId` از send-ack (TIMEUUID / v1، نه v7).
- تکراری‌ها حذف می‌شوند (اولی می‌ماند). بعد از آن ۱..۳۰.
- `epoch` / `participantHash` / `ciphertext` / `clientMessageId` نفرستید.

---

## موفقیت — `group:delete:message:ack`

فقط وقتی **همه** هدف‌ها حذف شدند:

```json
{
  "event": "group:delete:message:ack",
  "status": "success",
  "data": {
    "groupId": "<uuidv7>",
    "targetMessageIds": ["<TIMEUUID>"],
    "userIds": ["<uuidv7>"]
  }
}
```

`userIds` هیچ‌وقت `null` نیست. `[]` = all-replay؛ receive نیاید.

سپس برای هر هدف یک receive type 2 (ciphertext خالی). Dedupe روی
`messageId` ردیف DELETE. مبدأ ممکن است ack + N receive بگیرد.

---

## خطاها

| ایونت | کار |
|---|---|
| `group:message:notfound` | این **موفقیت نیست**. idهای داخلش را hide-as-deleted نکنید |
| `ACCESS_DENIED` | حداقل یکی مال شما نیست؛ کل batch نوشته نشده. بدون آن‌ها retry |
| `BAD_REQUEST` | دسته خالی/>۳۰، id غیر TIMEUUID |
| `INTERNAL_SERVER_ERROR` | بعداً retry؛ تکرار برای مالک ایمن است |

`group:notfound` و `group:fence:mismatch` از این ایونت نمی‌آیند.

---

## TypeScript

```ts
socket.emit("group:delete:message", {
  groupId,
  targetMessageIds: [bodyMessageId],
});

function onDeleteAck(data: { targetMessageIds: string[]; userIds: string[] }) {
  for (const id of data.targetMessageIds) markDeletedForEveryone(id);
}
```
