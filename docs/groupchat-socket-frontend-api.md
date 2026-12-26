# Group Chat — Socket.IO Frontend API

قرارداد فعلی gateway برای تیم فرانت‌اند. هویت (`userId` / `deviceId`) همیشه از session می‌آید و از payload خوانده نمی‌شود.

Envelope استاندارد سرور → کلاینت:

```json
{
  "event": "<event-name>",
  "status": "success",
  "data": { }
}
```

خطاهای استاندارد معمولاً روی کانال error جدا با کدهایی مثل `BAD_REQUEST` / `ACCESS_DENIED` / `INTERNAL_SERVER_ERROR` می‌آیند. بعضی missها هم `status: "success"` دارند (مثل `group:notfound`).

---

## ۰. شناسه‌ها و enumها

| نوع | فرمت |
|---|---|
| `groupId` / `deviceId` / `requestId` / `userId` | UUIDv7 (canonical lowercase) |
| `messageId` / `targetMessageId` / `clearedBefore` / `groupVersion` / `systemMessageId` | TIMEUUID = UUID v1 (canonical lowercase) |
| `ciphertext` / `skdm` | standard base64 |

**`messageType` روی timeline / receive / sync**

| مقدار | معنی |
|---|---|
| `1` | body |
| `2` | delete control |
| `3` | edit control |
| `4` | status / system (غالباً E2E یا server system row) |

**نقش عضو (`fromRole` / `toRole` / `newOwnerPreviousRole`)**

| مقدار | نقش |
|---|---|
| `1` | OWNER |
| `2` | ADMIN |
| `3` | MEMBER |

**تیک receipt (`status` روی sync/live)**

| مقدار | معنی |
|---|---|
| `1` | delivered |
| `2` | read |

---

## ۱. `IDENTIFY` و لیست گروه‌ها (`groupVersion`)

ایونت inbound جدا برای لیست گروه‌ها (`group:list`) **حذف شده** است. لیست بعد از `IDENTIFY` به‌صورت async با `group:list:ack` می‌آید.

### Request — `IDENTIFY`

همه فیلدها اختیاری‌اند. بدنه خالی هم معتبر است.

```json
{
  "lastDeviceEventSeq": 42,
  "appState": "foreground",
  "chatStatesUpdatedAfterMs": 1760000000000,
  "groupVersion": "c232ab00-9414-11ec-b3c8-9f6bdeced846"
}
```

| فیلد | الزام | توضیح |
|---|---|---|
| `lastDeviceEventSeq` | اختیاری (`>= 0`) | آخرین device_seq اعمال‌شده؛ برای replay |
| `appState` | اختیاری | `"foreground"` \| `"background"` (خالی → foreground) |
| `chatStatesUpdatedAfterMs` | اختیاری (`>= 0`) | توکن قبلی chat states |
| `groupVersion` | **اختیاری** | TIMEUUID نسخهٔ کش‌شدهٔ لیست گروه‌ها |

- اگر `groupVersion` پر باشد و TIMEUUID نباشد → `BAD_REQUEST` + disconnect
- اگر خالی/omit باشد → سرور همیشه لیست کامل را می‌فرستد
- اگر برابر نسخهٔ سرور باشد → لیست دوباره خوانده نمی‌شود (`synced: false`, `groups: null`)

### Response — `IDENTIFY_ACK`

همان شکل قبلی (`profile`, `config`, `devices`, `chatStates`, …). جزئیات غیرگروهی خارج از این سند است.

### Push async — `group:list:ack`

بعد از `IDENTIFY_ACK`، در بک‌گراند:

**لیست تازه**

```json
{
  "event": "group:list:ack",
  "status": "success",
  "data": {
    "version": "c232ab00-9414-11ec-b3c8-9f6bdeced846",
    "synced": true,
    "groups": [
      { "groupId": "018f0000-0000-7000-8000-000000000001", "isActive": true, "createdBy": "018f0000-0000-7000-8000-0000000000aa", "joinedAt": "2026-01-02T03:04:05.123456789Z" },
      { "groupId": "018f0000-0000-7000-8000-000000000002", "isActive": false, "createdBy": "018f0000-0000-7000-8000-0000000000aa", "joinedAt": "2026-02-03T04:05:06Z" }
    ]
  }
}
```

**نسخه بدون تغییر**

```json
{
  "event": "group:list:ack",
  "status": "success",
  "data": {
    "version": "c232ab00-9414-11ec-b3c8-9f6bdeced846",
    "synced": false,
    "groups": null
  }
}
```

| فیلد | معنی |
|---|---|
| `version` | همیشه نسخهٔ سرور (TIMEUUID یا `"-"` اگر ردیف Cassandra نباشد) |
| `synced: true` | لیست تازه آمده؛ `groups` را جایگزین کش کنید |
| `synced: false` | نسخه یکی بوده؛ کش را نگه دارید (`groups` برابر `null` است) |
| `groups: null` | همراه `synced: false` — snapshot نیست |
| `groups: []` | کاربر گروهی ندارد |
| `isActive: false` | leave/remove شده ولی ردیف هنوز هست |
| `createdBy` | سازندهٔ گروه؛ اگر ردیف قدیمی این مقدار را نداشته باشد رشتهٔ خالی است |
| `joinedAt` | زمان عضویت، RFC3339Nano به وقت UTC؛ اگر تنظیم نشده باشد رشتهٔ خالی است |

**توصیه فرانت:** `version` را ذخیره کنید و در IDENTIFY بعدی به‌عنوان `groupVersion` بفرستید.

---

## ۲. جدول خلاصه Client → Server

| ایونت | پاسخ اصلی |
|---|---|
| `group:chat:join` | (بدون ack) + ممکن است `group:members:online` |
| `group:chat:leave` | (بدون ack) |
| `group:fence` | `group:fence:ack` یا `group:notfound` |
| `group:send:message` | `group:send:message:ack` (+ fan-out receive) |
| `group:edit:message` | `group:edit:message:ack` (+ fan-out receive) |
| `group:delete:message` | `group:delete:message:ack` (+ fan-out receive) |
| `group:delete:message:me` | `group:delete:message:me:ack` (همه دستگاه‌های خود کاربر) |
| `group:clear:chat` | `group:clear:chat:ack` (همه دستگاه‌های خود کاربر) |
| `group:keys:get` | `group:keys:get:ack` |
| `group:keys:put` | `group:keys:put:ack` |
| `group:devices:get` | `group:devices:get:ack` |
| `group:message:delivered` | `group:message:delivered:ack` |
| `group:message:read` | `group:message:read:ack` |
| `group:message:info` | `group:message:info:ack` |
| `group:receipts:sync` | `group:receipts:sync:ack` |
| `group:sync` | stream: `started` / `sender-keys` / `batch` / `done` یا `error` |

## ۳. جدول خلاصه Server → Client (push)

| ایونت | منبع |
|---|---|
| `group:list:ack` | بعد از `IDENTIFY` (version-gated) |
| `group:receive:message` | send / edit / delete موفق |
| `group:members:online` | بعد از join (اگر onlineCount > 0) |
| `group:presence:update` | تغییر ONLINE/OFFLINE عضو |
| `group:state:changed` | Kafka `group.events` (groupevent) |
| `group:message:delivered:sync` | تیک delivered زنده برای فرستنده |
| `group:message:read:sync` | تیک read زنده برای فرستنده |
| `group:fence:mismatch` | رد fence روی write |
| `group:notfound` | گروه ناموجود / غیرعضو |
| `group:message:notfound` | پیام هدف پیدا نشد / body نیست |

---

## ۴. حضور در گروه

### `group:chat:join`

```json
{ "groupId": "018f0000-0000-7000-8000-000000000001" }
```

- miss → `group:notfound` `{ "groupId" }`
- اگر last-seen برای viewer باز باشد و عضو online باشد → ممکن است `group:members:online` بیاید:

```json
{
  "event": "group:members:online",
  "status": "success",
  "data": { "groupId": "...", "onlineCount": 3 }
}
```

### `group:chat:leave`

```json
{ "groupId": "018f0000-0000-7000-8000-000000000001" }
```

### `group:presence:update` (push)

```json
{
  "event": "group:presence:update",
  "status": "success",
  "data": { "groupId": "...", "status": "ONLINE" }
}
```

`status`: `"ONLINE"` | `"OFFLINE"` — کلاینت شمارنده را +1/−1 کند.

---

## ۵. Fence و دستگاه‌ها

### `group:fence` → `group:fence:ack`

**Request**

```json
{ "groupId": "018f0000-0000-7000-8000-000000000001" }
```

**Ack**

```json
{
  "event": "group:fence:ack",
  "status": "success",
  "data": {
    "groupId": "...",
    "epoch": 3,
    "participantMobileRevision": "...",
    "participantWebRevision": "...",
    "userIds": ["...", "..."]
  }
}
```

miss → `group:notfound`.

### `group:devices:get` → `group:devices:get:ack`

```json
{ "groupId": "..." }
```

```json
{
  "event": "group:devices:get:ack",
  "status": "success",
  "data": {
    "groupId": "...",
    "devices": [{ "userId": "...", "deviceId": "..." }],
    "participantWebRevision": "..."
  }
}
```

`devices` هیچ‌وقت `null` نیست.

### `group:keys:get` → `group:keys:get:ack`

```json
{
  "queries": [
    { "groupId": "...", "senderDeviceId": "...", "epoch": 3 }
  ]
}
```

محدوده: ۱..۶۴ query. فقط hitها برمی‌گردند؛ miss حذف می‌شود. `keys` هیچ‌وقت `null` نیست.

### `group:keys:put` → `group:keys:put:ack`

```json
{
  "groupId": "...",
  "epoch": 3,
  "participantMobileRevision": "...",
  "participantWebRevision": "...",
  "distributions": [
    {
      "recipientUserId": "...",
      "recipientDeviceId": "...",
      "skdm": "<base64>"
    }
  ]
}
```

حداقل یکی از revisionها لازم است. fence mismatch → `group:fence:mismatch` (بدون `clientMessageId`). live fan-out ندارد.

---

## ۶. ارسال / ویرایش / حذف

### `group:send:message`

`SendGroupMessage` روی GMS همیشه body است. کلاینت `messageType` نفرستد (فیلد inbound نیست؛ type از ایونت مشخص می‌شود).

```json
{
  "groupId": "...",
  "clientMessageId": "local-1-128-chars",
  "epoch": 3,
  "participantMobileRevision": "...",
  "participantWebRevision": "...",
  "ciphertext": "<base64>",
  "distributions": []
}
```

**Ack**

```json
{
  "event": "group:send:message:ack",
  "status": "success",
  "data": {
    "groupId": "...",
    "messageId": "<TIMEUUID>",
    "clientMessageId": "local-1-128-chars",
    "sentAtMs": 1710000000000,
    "epoch": 3,
    "userIds": ["...", "..."]
  }
}
```

سپس برای اعضای `userIds` → `group:receive:message` با `messageType: 1`.

- fence reject → `group:fence:mismatch` (شامل `clientMessageId`)
- miss → `group:notfound`
- اعضای offline با PRIMARY offline ممکن است push `chat:group:new` بگیرند:

```json
{
  "groupId": "...",
  "messageId": "...",
  "messageType": "1",
  "senderUserId": "...",
  "senderDeviceId": "..."
}
```

### `group:receive:message` (push)

```json
{
  "event": "group:receive:message",
  "status": "success",
  "data": {
    "groupId": "...",
    "messageId": "...",
    "sentAtMs": 1710000000000,
    "messageType": 1,
    "senderUserId": "...",
    "senderDeviceId": "...",
    "epoch": 3,
    "ciphertext": "<base64>",
    "targetMessageId": ""
  }
}
```

| `messageType` | `targetMessageId` | `ciphertext` |
|---|---|---|
| `1` body | خالی | پر |
| `2` delete | پر | خالی |
| `3` edit | پر (اصلی) | پر |
| `4` status | خالی | بسته به منبع |

### `group:edit:message`

همان فیلدهای send + `targetMessageId` (TIMEUUID پیام body اصلی).

**Ack:** مثل send + `targetMessageId`. سپس receive با `messageType: 3`.

### `group:delete:message`

```json
{
  "groupId": "...",
  "targetMessageIds": ["<TIMEUUID>", "<TIMEUUID>"]
}
```

۱..۳۰ id (dedupe first-wins). همه موفق → ack + receive با `messageType: 2`. هر miss → `group:message:notfound` `{ groupId, targetMessageIds }` (بدون fan-out). غیرمالک → `ACCESS_DENIED` برای کل batch.

### `group:delete:message:me` (delete-for-me)

```json
{
  "groupId": "...",
  "targetMessageIds": ["<TIMEUUID>"]
}
```

۱..۱۵ id. Ack به همهٔ دستگاه‌های همان کاربر:

```json
{
  "event": "group:delete:message:me:ack",
  "status": "success",
  "data": {
    "groupId": "...",
    "targetMessageIds": ["..."],
    "deviceId": "..."
  }
}
```

### `group:clear:chat`

```json
{ "groupId": "..." }
```

```json
{
  "event": "group:clear:chat:ack",
  "status": "success",
  "data": {
    "groupId": "...",
    "clearedBefore": "<TIMEUUID>",
    "clearedAtMs": 1710000000000,
    "deviceId": "..."
  }
}
```

به همهٔ دستگاه‌های همان کاربر.

### `group:fence:mismatch`

```json
{
  "event": "group:fence:mismatch",
  "status": "success",
  "data": {
    "groupId": "...",
    "clientMessageId": "...",
    "epoch": 4,
    "participantMobileRevision": "...",
    "participantWebRevision": "...",
    "userIds": ["..."]
  }
}
```

روی put-keys فیلد `clientMessageId` نیست. بعد از mismatch: fence را عوض کنید، در صورت نیاز کلید/distribution را بازسازی کنید، retry.

---

## ۷. Receipts

### `group:message:delivered` / `group:message:read`

```json
{
  "groupId": "...",
  "messageIds": ["<TIMEUUID>"]
}
```

Ackها per-item هستند (`applied`, counts, `error`).

### Live برای فرستنده

- `group:message:delivered:sync`
- `group:message:read:sync`

```json
{
  "event": "group:message:delivered:sync",
  "status": "success",
  "data": {
    "groupId": "...",
    "messageId": "...",
    "status": 1,
    "expectedRecipientCount": 4,
    "timestamp": "2026-01-01T12:00:00Z"
  }
}
```

Offline recovery با pull زیر.

### `group:receipts:sync` → `group:receipts:sync:ack`

```json
{
  "groups": [
    { "groupId": "...", "updatedAfterMs": 0 }
  ]
}
```

۱..۲۰ گروه. Ack:

```json
{
  "event": "group:receipts:sync:ack",
  "status": "success",
  "data": {
    "items": [
      {
        "groupId": "...",
        "messageId": "...",
        "status": 2,
        "expectedRecipientCount": 4,
        "updatedAtMs": 1710000000000
      }
    ],
    "nextCursors": [
      { "groupId": "...", "updatedAfterMs": 1710000000000 }
    ],
    "hasMore": false
  }
}
```

### `group:message:info` → `group:message:info:ack`

```json
{ "groupId": "...", "messageId": "..." }
```

لیست receiptها per-user (`deliveredAtMs`, `readAtMs`).

---

## ۸. History sync — `group:sync`

**Request**

```json
{
  "requestId": "<UUIDv7>",
  "groups": [
    {
      "groupId": "<UUIDv7>",
      "lastMessageId": "",
      "historyVersion": 0,
      "epoch": 0
    }
  ]
}
```

حداکثر تعداد گروه از config است (پیش‌فرض ۵).

**Stream frames (originating socket only)**

| ایونت | نقش |
|---|---|
| `group:sync:started` | prelude / resync |
| `group:sync:sender-keys` | کلیدهای لازم قبل از batch |
| `group:sync:batch` | آیتم‌های timeline |
| `group:sync:done` | پایان موفق همه گروه‌ها |
| `group:sync:error` | خطای سطح request |

`group:sync:batch` item:

```json
{
  "messageId": "...",
  "sentAtMs": 1710000000000,
  "messageType": 1,
  "senderUserId": "...",
  "senderDeviceId": "...",
  "epoch": 3,
  "ciphertext": "<base64>",
  "targetMessageId": "",
  "systemPayload": null
}
```

برای `messageType: 4` (system): `ciphertext` معمولاً `""`، `senderDeviceId`/`senderUserId` خالی، و `systemPayload` یک **object تو‌در‌تو** است (Gateway رشتهٔ GMS را parse می‌کند؛ برای ردیف‌های غیرسیستمی `null`).

`group:sync:error.code`:

- `TOO_MANY_CONCURRENT_SYNCS`
- `TIMEOUT`
- `BAD_REQUEST`
- `INTERNAL_ERROR`

---

## ۹. `group:state:changed` (groupevent / Kafka)

یک ایونت سوکت، چند `action`. شکل کلی:

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "<discriminator>",
    "data": { }
  }
}
```

همزمان ممکن است status E2E (`messageType: 4`) هم بیاید — UI باید هر دو منبع را روی `groupId` / action / `systemMessageId` idempotent کند.

### ۹.۱ `group.created`

برای همهٔ `memberIds` زمان ساخت.

```json
{
  "action": "group.created",
  "data": {
    "groupId": "...",
    "ownerId": "...",
    "memberIds": ["..."],
    "membersCount": 3,
    "maxMembers": 500,
    "settings": {
      "joinPolicy": 1,
      "editGroupSettings": false,
      "sendNewMessages": true,
      "addOtherMembers": false,
      "inviteViaLink": false
    }
  }
}
```

`name` / `description` در این payload نیستند؛ کلاینت آن‌ها را جداگانه از API گروه می‌گیرد. `joinPolicy`: `1` invite-only، `2` anyone.

### ۹.۲ `group.you_were_added` (به کاربران تازه‌اضافه‌شده)

```json
{
  "action": "group.you_were_added",
  "data": {
    "groupId": "...",
    "addedBy": { "userId": "...", "displayName": "..." },
    "role": 3,
    "settings": {
      "joinPolicy": 1,
      "editGroupSettings": false,
      "sendNewMessages": true,
      "addOtherMembers": false,
      "inviteViaLink": false
    },
    "version": "...",
    "systemMessageId": "..."
  }
}
```

`version` یک TIMEUUID است.

### ۹.۳ `group.member_added` (به اعضای باقی‌مانده)

```json
{
  "action": "group.member_added",
  "data": {
    "groupId": "...",
    "addedBy": { "userId": "...", "displayName": "..." },
    "users": [
      { "userId": "...", "displayName": "..." }
    ],
    "version": "...",
    "systemMessageId": "..."
  }
}
```

`version` یک TIMEUUID است.

### ۹.۴ `group.you_were_removed`

```json
{
  "action": "group.you_were_removed",
  "data": {
    "groupId": "...",
    "removedBy": "...",
    "userId": "...",
    "version": "<TIMEUUID>",
    "systemMessageId": "..."
  }
}
```

### ۹.۵ `group.member_removed` (به باقی‌مانده‌ها)

```json
{
  "action": "group.member_removed",
  "data": {
    "groupId": "...",
    "removedBy": "...",
    "systemMessageId": "...",
    "userId": "...",
    "version": "<TIMEUUID>"
  }
}
```

### ۹.۶ `group.you_left`

```json
{
  "action": "group.you_left",
  "data": {
    "groupId": "...",
    "systemMessageId": "..."
  }
}
```

### ۹.۷ `group.member_left` (به باقی‌مانده‌ها)

```json
{
  "action": "group.member_left",
  "data": {
    "groupId": "...",
    "systemMessageId": "...",
    "userId": "...",
    "version": "..."
  }
}
```

### ۹.۸ `group.ownership_transferred` (همهٔ اعضای فعال)

```json
{
  "action": "group.ownership_transferred",
  "data": {
    "groupId": "...",
    "previousOwnerId": "...",
    "newOwnerId": "...",
    "newOwnerPreviousRole": 3,
    "systemMessageId": "..."
  }
}
```

### ۹.۹ `group.member_role_changed` (همهٔ اعضای فعال)

```json
{
  "action": "group.member_role_changed",
  "data": {
    "groupId": "...",
    "userId": "...",
    "fromRole": 3,
    "toRole": 2,
    "systemMessageId": "..."
  }
}
```

### ۹.۱۰ `group.name_updated` (همهٔ اعضای فعال)

```json
{
  "action": "group.name_updated",
  "data": {
    "groupId": "...",
    "updatedBy": "...",
    "systemMessageId": "..."
  }
}
```

نام جدید در payload نیست؛ کلاینت باید با `systemMessageId` / API گروه title را reconcile کند.

### ۹.۱۱ `group.description_updated` (همهٔ اعضای فعال)

```json
{
  "action": "group.description_updated",
  "data": {
    "groupId": "...",
    "updatedBy": "...",
    "systemMessageId": "..."
  }
}
```

توضیح جدید در payload نیست؛ همان الگوی reconcile با `systemMessageId`.

### ۹.۱۲ `group.settings_updated` (همهٔ اعضای فعال)

```json
{
  "action": "group.settings_updated",
  "data": {
    "groupId": "...",
    "settings": {
      "joinPolicy": 1,
      "editGroupSettings": false,
      "sendNewMessages": true,
      "addOtherMembers": false,
      "inviteViaLink": false
    },
    "systemMessageId": "..."
  }
}
```

### ۹.۱۳ `group.deleted`

```json
{
  "action": "group.deleted",
  "data": {
    "deletedBy": "...",
    "groupId": "...",
    "systemMessageId": "...",
    "version": "..."
  }
}
```

### جدول خلاصه state-changed

| action | مخاطب | فیلدهای مهم `data` |
|---|---|---|
| `group.created` | اعضا | `groupId`, `ownerId`, `memberIds`, `membersCount`, `maxMembers`, `settings` |
| `group.you_were_added` | افراد اضافه‌شده | `groupId`, `addedBy{userId, displayName}`, `role`, `settings`, `version` (TIMEUUID), `systemMessageId` |
| `group.member_added` | باقی اعضا | `groupId`, `addedBy{userId, displayName}`, `users[{userId, displayName}]`, `version` (TIMEUUID), `systemMessageId` |
| `group.you_were_removed` | فرد حذف‌شده | `groupId`, `removedBy`, `userId`, `version` (TIMEUUID), `systemMessageId` |
| `group.member_removed` | باقی اعضا | `groupId`, `removedBy`, `userId`, `version` (TIMEUUID), `systemMessageId` |
| `group.you_left` | فرد خارج‌شده | `groupId`, `systemMessageId` |
| `group.member_left` | باقی اعضا | `groupId`, `userId`, `version` (TIMEUUID), `systemMessageId` |
| `group.ownership_transferred` | همه فعال | `previousOwnerId`, `newOwnerId`, `newOwnerPreviousRole`, `systemMessageId` |
| `group.member_role_changed` | همه فعال | `userId`, `fromRole`, `toRole`, `systemMessageId` |
| `group.name_updated` | همه فعال | `groupId`, `updatedBy`, `systemMessageId` |
| `group.description_updated` | همه فعال | `groupId`, `updatedBy`, `systemMessageId` |
| `group.settings_updated` | همه فعال | `groupId`, `settings`, `systemMessageId` |
| `group.deleted` | اعضا (snapshot) | `deletedBy`, `groupId`, `version` (TIMEUUID), `systemMessageId` |

---

## ۱۰. جریان پیشنهادی کلاینت

1. بعد از اتصال: `IDENTIFY` با `groupVersion?` → منتظر `group:list:ack`؛ `version` را کش کنید.
2. باز کردن گروه: `group:chat:join` + `group:fence` (+ در صورت نیاز `group:devices:get` / `group:keys:get`).
3. تاریخچه: `group:sync` تا `group:sync:done`.
4. ارسال body: encrypt → `group:send:message` (بدون `messageType`).
5. روی ack: optimistic را با `messageId` نهایی کنید؛ روی receive dedupe کنید.
6. روی `group:fence:mismatch`: fence را عوض کنید و retry.
7. بعد از decrypt موفق body: `group:message:delivered` / `group:message:read`.
8. فرستنده به `*:sync` گوش دهد؛ offline با `group:receipts:sync` جبران کند.
9. به `group:state:changed` گوش دهید و roster/role/ownership محلی را به‌روز کنید؛ با status E2E روی `systemMessageId` dedupe کنید.

---

## ۱۱. نکات مهم

- ایونت inbound `group:list` وجود ندارد؛ فقط `group:list:ack` از مسیر IDENTIFY.
- `groupVersion` در IDENTIFY اجباری نیست؛ اگر پر باشد باید TIMEUUID باشد.
- `SendGroupMessage` فقط body است؛ `messageType` inbound نیست. delete/edit مسیر جدا دارند.
- هویت را هرگز از payload نفرستید / نخوانید.
- بسیاری از آرایه‌ها روی wire هرگز `null` نیستند (`[]` می‌آید). در `group:list:ack` اگر `synced` برابر `false` باشد، `groups` برابر `null` است و کش را عوض نکنید.
