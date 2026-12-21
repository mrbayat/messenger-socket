# Group Events — Socket.IO Frontend API

قرارداد فعلی Gateway برای ایونت‌های `groupevent` (مصرف Kafka `group.events` و push به سوکت). این سند برای پیاده‌سازی فرانت‌اند است.

---

## ۱. مدل کلی

همهٔ تغییرات وضعیت گروه روی **یک** ایونت سوکت می‌آیند:

```text
event = "group:state:changed"
```

Envelope استاندارد:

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

| لایه | معنی |
|---|---|
| `event` | همیشه `group:state:changed` |
| `status` | همیشه `success` برای این فریم‌ها |
| `data.action` | نوع رخداد — سوئیچ اصلی کلاینت |
| `data.data` | payload همان action |

Push به sessionهای زندهٔ کاربران هدف است (`RouteToUser`). offline با `group:sync` / `systemPayload` جبران می‌شود.

### نکتهٔ مهم

بعضی رخدادهای Kafka به **دو action متفاوت** روی سوکت تبدیل می‌شوند (مثلاً `group.member_added` → `group.you_were_added` برای اضافه‌شده‌ها و `group.member_added` برای بقیه). روی `data.action` سوکت سوئیچ کنید، نه لزوماً نام Kafka.

---

## ۲. شناسه‌ها و enumها

| نوع | فرمت |
|---|---|
| `groupId` / `userId` / `ownerId` / `removedBy` / `updatedBy` / … | UUIDv7 (canonical lowercase) |
| `addedBy` / `users[]` | object: `{ userId` (UUIDv7), `displayName` (رشته) `}` |
| `systemMessageId` | TIMEUUID (UUID v1) |
| `version` در add / remove / left / deleted | TIMEUUID (رشته) |

**نقش (`role` / `fromRole` / `toRole` / `newOwnerPreviousRole`)**

| مقدار | نقش |
|---|---|
| `1` | OWNER |
| `2` | ADMIN |
| `3` | MEMBER |

**`settings.joinPolicy`**

| مقدار | معنی |
|---|---|
| `1` | invite-only |
| `2` | anyone |

**شکل مشترک `settings`**

```json
{
  "joinPolicy": 1,
  "editGroupSettings": false,
  "sendNewMessages": true,
  "addOtherMembers": false,
  "inviteViaLink": false
}
```

---

## ۳. جدول خلاصه actionها

| `data.action` | مخاطب | فیلدهای `data.data` |
|---|---|---|
| `group.created` | `memberIds` | `groupId`, `ownerId`, `memberIds`, `membersCount`, `maxMembers`, `settings` |
| `group.you_were_added` | افراد تازه‌اضافه‌شده | `groupId`, `addedBy{userId, displayName}`, `role`, `settings`, `version` (TIMEUUID), `systemMessageId` |
| `group.member_added` | باقی اعضا | `groupId`, `addedBy{userId, displayName}`, `users[{userId, displayName}]`, `version` (TIMEUUID), `systemMessageId` |
| `group.you_were_removed` | فرد حذف‌شده | `groupId`, `removedBy`, `userId`, `version` (TIMEUUID), `systemMessageId` |
| `group.member_removed` | باقی اعضا | `groupId`, `removedBy`, `userId`, `version` (TIMEUUID), `systemMessageId` |
| `group.you_left` | فرد خارج‌شده | `groupId`, `systemMessageId` |
| `group.member_left` | باقی اعضا | `groupId`, `userId`, `version` (TIMEUUID), `systemMessageId` |
| `group.ownership_transferred` | همهٔ اعضای فعال | `groupId`, `previousOwnerId`, `newOwnerId`, `newOwnerPreviousRole`, `systemMessageId` |
| `group.member_role_changed` | همهٔ اعضای فعال | `groupId`, `userId`, `fromRole`, `toRole`, `systemMessageId` |
| `group.name_updated` | همهٔ اعضای فعال | `groupId`, `updatedBy`, `systemMessageId` |
| `group.description_updated` | همهٔ اعضای فعال | `groupId`, `updatedBy`, `systemMessageId` |
| `group.settings_updated` | همهٔ اعضای فعال | `groupId`, `settings`, `systemMessageId` |
| `group.deleted` | اعضا (snapshot حذف) | `groupId`, `deletedBy`, `version` (TIMEUUID), `systemMessageId` |
| `group.avatar_updated` | همهٔ اعضای فعال | `groupId`, `updatedBy`, `systemMessageId` |
| `group.avatar_deleted` | همهٔ اعضای فعال | `groupId`, `deletedBy`, `systemMessageId` |

---

## ۴. جزئیات هر action

### ۴.۱ `group.created`

وقتی گروه ساخته می‌شود. به همهٔ `memberIds` (شامل owner).

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.created",
    "data": {
      "groupId": "018f0000-0000-7000-8000-000000000001",
      "ownerId": "018f1111-0000-7000-8000-0000000000aa",
      "memberIds": [
        "018f1111-0000-7000-8000-0000000000aa",
        "018f2222-0000-7000-8000-0000000000bb"
      ],
      "membersCount": 2,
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
}
```

`name` / `description` در این payload نیستند — از API گروه بگیرید.

**کار کلاینت:** گروه را در لیست محلی بسازید؛ roster و settings را از همین فریم پر کنید.

---

### ۴.۲ اضافه شدن عضو — دو فریم

از یک Kafka `group.member_added` دو سوکت می‌آید.

#### `group.you_were_added` → به `users[].userId` اضافه‌شده

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.you_were_added",
    "data": {
      "groupId": "018f0000-0000-7000-8000-000000000001",
      "addedBy": {
        "userId": "018f1111-0000-7000-8000-0000000000aa",
        "displayName": "Owner"
      },
      "role": 3,
      "settings": {
        "joinPolicy": 1,
        "editGroupSettings": false,
        "sendNewMessages": true,
        "addOtherMembers": false,
        "inviteViaLink": false
      },
      "version": "5c1f3a22-b81d-11f1-9a3e-4d2c8e7f1a90",
      "systemMessageId": "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90"
    }
  }
}
```

گیرنده خودش را می‌داند؛ `users` اینجا نیست. `version` یک TIMEUUID است (جدا از `systemMessageId`).

**کار کلاینت:** گروه را به لیست اضافه کنید / فعال کنید؛ `role` و `settings` را اعمال کنید؛ `version` را نگه دارید؛ با `systemMessageId` ردیف سیستمی را بسازید یا از sync بگیرید.

#### `group.member_added` → به بقیهٔ اعضا

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.member_added",
    "data": {
      "groupId": "018f0000-0000-7000-8000-000000000001",
      "addedBy": {
        "userId": "018f1111-0000-7000-8000-0000000000aa",
        "displayName": "Owner"
      },
      "users": [
        {
          "userId": "018f2222-0000-7000-8000-0000000000bb",
          "displayName": "Alice"
        },
        {
          "userId": "018f3333-0000-7000-8000-0000000000cc",
          "displayName": "Bob"
        }
      ],
      "version": "5c1f3a22-b81d-11f1-9a3e-4d2c8e7f1a90",
      "systemMessageId": "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90"
    }
  }
}
```

**کار کلاینت:** `users` را به roster اضافه کنید؛ `version` را نگه دارید؛ پیام سیستمی را با `systemMessageId` idempotent کنید. `role` / `settings` اینجا نیستند (فقط روی `you_were_added`).

---

### ۴.۳ حذف عضو — دو فریم

#### `group.you_were_removed` → فرد حذف‌شده

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.you_were_removed",
    "data": {
      "groupId": "018f0000-0000-7000-8000-000000000001",
      "removedBy": "018f1111-0000-7000-8000-0000000000aa",
      "userId": "018f2222-0000-7000-8000-0000000000bb",
      "version": "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90",
      "systemMessageId": "5c1f3a24-b81d-11f1-9a3e-4d2c8e7f1a90"
    }
  }
}
```

`version` اینجا **TIMEUUID** (رشته) است.

**کار کلاینت:** عضویت را غیرفعال / گروه را از لیست فعال بردارید؛ UI «حذف شدید» را نشان دهید.

#### `group.member_removed` → باقی اعضا

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.member_removed",
    "data": {
      "groupId": "018f0000-0000-7000-8000-000000000001",
      "removedBy": "018f1111-0000-7000-8000-0000000000aa",
      "userId": "018f2222-0000-7000-8000-0000000000bb",
      "version": "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90",
      "systemMessageId": "5c1f3a24-b81d-11f1-9a3e-4d2c8e7f1a90"
    }
  }
}
```

**کار کلاینت:** `userId` را از roster محلی حذف کنید؛ پیام سیستمی را با `systemMessageId` اضافه کنید.

---

### ۴.۴ ترک گروه — دو فریم

#### `group.you_left` → فرد خارج‌شده

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.you_left",
    "data": {
      "groupId": "018f0000-0000-7000-8000-000000000001",
      "systemMessageId": "5c1f3a25-b81d-11f1-9a3e-4d2c8e7f1a90"
    }
  }
}
```

متفاوت از `you_were_removed`: ترک اختیاری است.

#### `group.member_left` → باقی اعضا

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.member_left",
    "data": {
      "groupId": "018f0000-0000-7000-8000-000000000001",
      "userId": "018f2222-0000-7000-8000-0000000000bb",
      "version": "5c1f3a25-b81d-11f1-9a3e-4d2c8e7f1a90",
      "systemMessageId": "5c1f3a25-b81d-11f1-9a3e-4d2c8e7f1a90"
    }
  }
}
```

`version` اینجا **TIMEUUID** (رشته) است.

---

### ۴.۵ `group.ownership_transferred`

به همهٔ اعضای فعال.

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.ownership_transferred",
    "data": {
      "groupId": "018f0000-0000-7000-8000-000000000001",
      "previousOwnerId": "018f1111-0000-7000-8000-0000000000aa",
      "newOwnerId": "018f2222-0000-7000-8000-0000000000bb",
      "newOwnerPreviousRole": 3,
      "systemMessageId": "5c1f3a26-b81d-11f1-9a3e-4d2c8e7f1a90"
    }
  }
}
```

**کار کلاینت:** owner محلی را عوض کنید؛ نقش قبلی owner جدید (`newOwnerPreviousRole`) را در roster اعمال کنید.

---

### ۴.۶ `group.member_role_changed`

به همهٔ اعضای فعال.

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.member_role_changed",
    "data": {
      "groupId": "018f0000-0000-7000-8000-000000000001",
      "userId": "018f2222-0000-7000-8000-0000000000bb",
      "fromRole": 3,
      "toRole": 2,
      "systemMessageId": "5c1f3a27-b81d-11f1-9a3e-4d2c8e7f1a90"
    }
  }
}
```

**کار کلاینت:** نقش `userId` را از `fromRole` به `toRole` عوض کنید.

---

### ۴.۷ `group.name_updated`

به همهٔ اعضای فعال. نام جدید در payload نیست.

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.name_updated",
    "data": {
      "groupId": "018f0000-0000-7000-8000-000000000001",
      "updatedBy": "018f1111-0000-7000-8000-0000000000aa",
      "systemMessageId": "5c1f3a28-b81d-11f1-9a3e-4d2c8e7f1a90"
    }
  }
}
```

**کار کلاینت:** title را با API / `systemMessageId` (یا sync `systemPayload`) reconcile کنید؛ `updatedBy` را برای UI «چه کسی عوض کرد» نگه دارید.

---

### ۴.۸ `group.description_updated`

به همهٔ اعضای فعال. توضیح جدید در payload نیست.

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.description_updated",
    "data": {
      "groupId": "018f0000-0000-7000-8000-000000000001",
      "updatedBy": "018f1111-0000-7000-8000-0000000000aa",
      "systemMessageId": "5c1f3a29-b81d-11f1-9a3e-4d2c8e7f1a90"
    }
  }
}
```

---

### ۴.۹ `group.settings_updated`

به همهٔ اعضای فعال. settings کامل می‌آید — جایگزین کش محلی کنید.

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.settings_updated",
    "data": {
      "groupId": "018f0000-0000-7000-8000-000000000001",
      "settings": {
        "joinPolicy": 1,
        "editGroupSettings": false,
        "sendNewMessages": true,
        "addOtherMembers": false,
        "inviteViaLink": false
      },
      "systemMessageId": "5c1f3a2b-b81d-11f1-9a3e-4d2c8e7f1a90"
    }
  }
}
```

---

### ۴.۱۰ `group.deleted`

به اعضای snapshot زمان حذف.

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.deleted",
    "data": {
      "groupId": "018f0000-0000-7000-8000-000000000001",
      "deletedBy": "018f1111-0000-7000-8000-0000000000aa",
      "version": "5c1f3a2a-b81d-11f1-9a3e-4d2c8e7f1a90",
      "systemMessageId": "5c1f3a2a-b81d-11f1-9a3e-4d2c8e7f1a90"
    }
  }
}
```

`version` اینجا **TIMEUUID** (رشته) است. `memberIds` به سوکت نمی‌آید.

**کار کلاینت:** گروه را حذف / آرشیو کنید؛ chat را ببندید.

---

### ۴.۱۱ `group.avatar_updated`

عکس گروه ست یا عوض شده است (منبع: ایونت `group_avatar.updated` از file-manager-service). به همهٔ اعضای فعال.

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.avatar_updated",
    "data": {
      "groupId": "018f0000-0000-7000-8000-000000000001",
      "updatedBy": "018f1111-0000-7000-8000-0000000000aa",
      "systemMessageId": "5085729e-fd46-11f1-bb85-89751dbc2e6d"
    }
  }
}
```

خود عکس، `fileId` و هیچ اطلاعات استوریجی در payload نیست. `version` ندارد.

`systemMessageId` یک TIMEUUID (UUID v1) است که خود تغییر را نام‌گذاری می‌کند: زمانش زمان واقعی تغییر است و اگر همین تغییر دوباره تحویل شود (at-least-once) همان مقدار را دارد. مثل بقیهٔ actionها با آن dedupe کنید. در ایونت‌های قدیمی‌تر از این فیلد ممکن است خالی (`""`) باشد.

**کار کلاینت:** عکس گروه را دوباره از `GET /api/file-manager/v1/groups/:groupId/profile-picture/download` بگیرید و کش محلی را جایگزین کنید؛ `updatedBy` را برای UI «چه کسی عوض کرد» نگه دارید.
`updatedBy` معمولاً شناسهٔ کاربر است؛ در ایونت‌های ابزار یک‌بارهٔ backfill مقدار `"backfill"` است و در ایونت‌های قدیمی‌تر از این فیلد ممکن است خالی (`""`) باشد — در این دو حالت «چه کسی» را نمایش ندهید.

---

### ۴.۱۲ `group.avatar_deleted`

عکس گروه حذف شده است (منبع: ایونت `group_avatar.deleted` از file-manager-service). به همهٔ اعضای فعال.

```json
{
  "event": "group:state:changed",
  "status": "success",
  "data": {
    "action": "group.avatar_deleted",
    "data": {
      "groupId": "018f0000-0000-7000-8000-000000000001",
      "deletedBy": "018f1111-0000-7000-8000-0000000000aa",
      "systemMessageId": "50bd176c-fd46-11f1-9fd6-cd8eb29350ae"
    }
  }
}
```

**کار کلاینت:** عکس کش‌شده را پاک کنید و آواتار پیش‌فرض گروه را نشان دهید؛ `deletedBy` را برای UI نگه دارید (اگر خالی بود نمایش ندهید). `systemMessageId` همان معنای `group.avatar_updated` را دارد (TIMEUUID، ثابت برای هر تحویل دوباره‌ی همین حذف).

---

## ۵. رابطه با timeline / sync

| منبع | نقش |
|---|---|
| `group:state:changed` | live / UI فوری |
| `group:sync:batch` با `messageType: 4` + `systemPayload` | تاریخچه / offline |
| `systemMessageId` | کلید dedupe بین state-changed و ردیف سیستمی |

الگوی پیشنهادی:

1. روی `group:state:changed` فوراً roster/settings/UI را به‌روز کنید.
2. اگر `systemMessageId` دارید، ردیف timeline را با همان id upsert کنید (idempotent).
3. اگر بعداً همان id در sync آمد، دوباره نسازید.

برای `name_updated` / `description_updated` محتوا در state-changed نیست؛ یا از `systemPayload` در sync بخوانید یا API گروه را بزنید.

---

## ۶. ایونت‌های جانبی همان consumer (receipt)

همان topic `group.events` تیک receipt زنده هم دارد؛ این‌ها **`group:state:changed` نیستند**:

| ایونت سوکت | مخاطب |
|---|---|
| `group:message:delivered:sync` | فرستنده |
| `group:message:read:sync` | فرستنده |

جزئیات قرارداد chat در `docs/groupchat-socket-frontend-api.md` است.

---

## ۷. چک‌لیست پیاده‌سازی فرانت

1. یک listener روی `group:state:changed` بگذارید و روی `data.action` سوئیچ کنید.
2. همهٔ ۱۵ action بالا را handle کنید (unknown را log و ignore).
3. برای add/remove/left دو شاخهٔ you_* و member_* را جدا پیاده کنید.
4. `settings` را از `created` / `you_were_added` / `settings_updated` به‌صورت replace اعمال کنید.
5. `version` در add / remove / left / deleted یک TIMEUUID (رشته) است.
6. با `systemMessageId` با sync/system rows dedupe کنید.
7. بعد از `you_were_removed` / `you_left` / `deleted`، room گروه را leave کنید و state محلی را پاک کنید.

---

## ۸. نمونهٔ handler شبه‌کد

```ts
socket.on("group:state:changed", (envelope) => {
  if (envelope.status !== "success") return;
  const { action, data } = envelope.data;

  switch (action) {
    case "group.created":
      // upsert group + roster + settings
      break;
    case "group.you_were_added":
      // join local group list; apply role + settings; keep version (TIMEUUID)
      break;
    case "group.member_added":
      // add data.users to roster; keep version (TIMEUUID)
      break;
    case "group.you_were_removed":
    case "group.you_left":
      // deactivate membership / leave UI
      break;
    case "group.member_removed":
    case "group.member_left":
      // remove data.userId from roster
      break;
    case "group.ownership_transferred":
      // update owner + roles
      break;
    case "group.member_role_changed":
      // set role of data.userId to data.toRole
      break;
    case "group.name_updated":
    case "group.description_updated":
      // reconcile via API or systemMessageId
      break;
    case "group.settings_updated":
      // replace local settings with data.settings
      break;
    case "group.deleted":
      // remove group locally
      break;
    case "group.avatar_updated":
      // re-fetch the group picture from file-manager; data.updatedBy = who changed it
      break;
    case "group.avatar_deleted":
      // drop the cached picture, show the default; data.deletedBy = who removed it
      break;
    default:
      // ignore unknown
      break;
  }
});
```
