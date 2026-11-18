# ۸. `group:receive:message`

ردیف زندهٔ تایم‌لاین. شما این را **نمی‌فرستید**.

قبلی: [07-group-send-message.md](./07-group-send-message.md) · بعدی: [09-group-messages-list.md](./09-group-messages-list.md)

| | |
|---|---|
| جهت | سرور → شما |
| چه کسی می‌گیرد | هر session زندهٔ userهای `userIds` آن write |
| شکل | یک آیتم list + `groupId` |

---

## چه می‌کند

بعد از persist **تازه** (نه replay) یکی از این‌ها می‌آید:

| منبع | `messageType` | کار UI |
|---|---|---|
| `group:send:message` | `1` | پیام را append کنید |
| `group:delete:message` (همهٔ هدف‌ها OK) | `2` | پیام `targetMessageId` را به‌عنوان حذف‌شده نشان دهید؛ `ciphertext` خالی است. **یک فریم per هدف** |
| `group:edit:message` | `3` | ciphertext را روی `targetMessageId` عوض کنید |

Replay (`userIds: []` روی ack) این ایونت را نمی‌سازد.

سوکت نویسنده ممکن است **هم ack و هم receive** بگیرد. Dedupe روی `messageId`
(برای type 2/3 = id ردیف DELETE/EDIT، نه id بدنه).

آفلاین: این ایونت replay نمی‌شود. [09-group-messages-list.md](./09-group-messages-list.md).

---

## شکل

```json
{
  "event": "group:receive:message",
  "status": "success",
  "data": {
    "groupId": "<uuidv7>",
    "messageId": "<TIMEUUID>",
    "sentAtMs": 0,
    "messageType": 1,
    "senderUserId": "<uuidv7>",
    "senderDeviceId": "<uuidv7>",
    "epoch": 1,
    "ciphertext": "<standard base64>",
    "targetMessageId": "",
    "revision": 0
  }
}
```

| فیلد | type 1 | type 2 | type 3 |
|---|---|---|---|
| `messageId` | id بدنه | id ردیف DELETE | id ردیف EDIT |
| `targetMessageId` | `""` | id بدنه | id بدنه |
| `ciphertext` | پیام | `""` | متن جدید |
| `revision` | `0` | `target.revision+1` | `target.revision+1` |
| `senderUserId` / `senderDeviceId` | نویسنده | کسی که حذف کرده | کسی که ویرایش کرده |

روی receive این‌ها **نیستند:** `userIds`, `clientMessageId`, `distributions`.

Decrypt: اگر زنجیرهٔ `(groupId, senderDeviceId, epoch)` را ندارید
→ [06-group-keys-get.md](./06-group-keys-get.md).

---

## کار کلاینت

```ts
function onReceive(data: ReceiveData) {
  if (seen.has(data.messageId)) return;
  seen.add(data.messageId);

  if (data.messageType === 1) appendBody(data);
  else if (data.messageType === 2) applyDelete(data.targetMessageId);
  else if (data.messageType === 3) applyEdit(data.targetMessageId, data.ciphertext);
}
```

- type 2/3 را به‌عنوان پیام جدید در لیست نگذارید.
- hide/clear/read از این ایونت نمی‌آیند؛ آن‌ها ack/sync خودشان را دارند.

---

## اشتباهات رایج

- ساختن inbound به نام `group:receive:message`.
- Dedupe روی `targetMessageId` (چند edit پشت سر هم را می‌بلعد).
- انتظار DeviceEventStore برای receive از‌دست‌رفته.
- وقتی delete mixed fail شد انتظار receive — آن مسیر فقط `group:message:notfound` است.
