# ۱۶. `group:state:changed`

تغییر مدیریت گروه (ساخت، عضو، نقش، حذف). شما این را **نمی‌فرستید**.

قبلی: [15-group-unread-get.md](./15-group-unread-get.md) · فهرست: [00-overview.md](./00-overview.md)

مثال‌های JSON بیشتر: [`../frontend-group-state-changed.md`](../frontend-group-state-changed.md)

| | |
|---|---|
| جهت | سرور → شما (از Kafka `group.events`) |
| inbound معادل | ندارد |
| آفلاین | فریم از‌دست می‌رود؛ با باز کردن / sync گروه تازه کنید |

---

## چه می‌کند

همهٔ actionها **یک** نام ایونت دارند. یک listener، بعد سوییچ روی `data.action`.

بعد از عوض شدن roster (`member_added` / `removed` / `left` / `you_were_added`)
fence را دوباره بخوانید — [02-group-fence.md](./02-group-fence.md) —
و اگر `deviceHash` عوض شد دستگاه و کلید را به‌روز کنید.

---

## گوش دادن

```ts
socket.on("message", (envelope) => {
  if (envelope.event !== "group:state:changed") return;
  const { action, data } = envelope.data;
  switch (action) {
    case "group.you_were_added":
      insertGroup(data.groupId);
      socket.emit("group:fence", { groupId: data.groupId });
      break;
  }
});
```

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.member_added",
    "data": { "groupId": "<uuidv7>", "userIds": ["<uuidv7>"], "version": 8 }
  }
}
```

اگر `version` هست و `incoming.version <= local.version` فریم را نادیده بگیرید.

فریم‌های `you_*` شخصی‌اند. فریم‌های roster موضوع را در گیرنده‌ها ندارند.

---

## کاتالوگ action

| `action` | چرا شما گرفتید | UI |
|---|---|---|
| `group.created` | عضو مؤسس هستید | گروه را در لیست بگذارید |
| `group.updated` | عضو فعلی | نام / توضیح |
| `group.settings_updated` | عضو فعلی | تنظیمات را با همین آبجکت عوض کنید (diff نیست) |
| `group.you_were_added` | **شما** اضافه شدید | گروه را insert کنید؛ fence بزنید |
| `group.member_added` | کس دیگری اضافه شد | `userIds` را به roster | نقش روی payload نیست |
| `group.you_were_removed` | **شما** kick شدید | گروه را بردارید. `version` ندارد |
| `group.member_removed` | کس دیگری kick شد | `userId` را از roster |
| `group.you_left` | **شما** داوطلبانه رفتید | گروه را بردارید. `version` ندارد |
| `group.member_left` | کس دیگری رفت | `userId` را از roster |
| `group.your_role_changed` | نقش **شما** عوض شد | badge / مجوز |
| `group.member_role_changed` | نقش دیگری عوض شد | نقش آن `userId` |
| `group.you_became_owner` | **شما** owner شدید | نقش = `1` |
| `group.ownership_transferred` | owner عوض شد (شما owner جدید نیستید؛ owner قبلی این را می‌گیرد) | `newOwnerId` = owner؛ `previousOwnerId` دیگر owner نیست |
| `group.deleted` | گروه حذف شد | از لیست بردارید؛ منتظر you_left نمانید |

---

## Enumها

نقش: `0` نامشخص · `1` owner · `2` admin · `3` member

`joinPolicy`: `0` نامشخص · `1` فقط دعوت · `2` همه

---

## فیلدهای داخلی `data.data`

| `action` | فیلدها |
|---|---|
| `group.created` | `groupId`, `name`, `description`, `ownerId`, `memberIds[]`, `membersCount`, `maxMembers`, `version` |
| `group.updated` | `groupId`, `name`, `description`, `version` |
| `group.settings_updated` | `groupId`, `joinPolicy`, `addOtherMembers`, `editGroupSettings`, `inviteViaLink`, `sendNewMessages`, `version` |
| `group.you_were_added` | `groupId`, `version` |
| `group.member_added` | `groupId`, `userIds[]`, `version` |
| `group.you_were_removed` | `groupId` |
| `group.member_removed` | `groupId`, `userId`, `version` |
| `group.you_left` | `groupId` |
| `group.member_left` | `groupId`, `userId`, `version` |
| `group.your_role_changed` | `groupId`, `fromRole`, `toRole`, `version` |
| `group.member_role_changed` | `groupId`, `userId`, `fromRole`, `toRole`, `version` |
| `group.you_became_owner` | `groupId`, `version` |
| `group.ownership_transferred` | `groupId`, `newOwnerId`, `previousOwnerId`, `version` |
| `group.deleted` | `groupId`, `deletedBy`, `version` |

ساخت / افزودن عضو / تغییر نقش را با emit این ایونت انجام ندهید —
آن‌ها API سرویس group هستند. اینجا فقط نتیجه را می‌شنوید.

---

## اشتباهات رایج

- یک `socket.on` جدا per action.
- `member_removed` را «من را کردند بیرون» گرفتن.
- بعد از roster change، fence را refresh نکردن → send بعدی mismatch می‌شود.
- `you_were_removed` را با `you_left` یکی دانستن (kick در برابر خروج).
