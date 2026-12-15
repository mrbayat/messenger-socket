# Group Chat — FAQ کلاینت (GMS + Socket Gateway)

پاسخ‌ها بر اساس رفتار واقعی `group-messaging-service` و `socket-gateway-service` (`new-apigateway-socket`) است.

---

## ۱. آیا روی `clientMessageId` dedupe دارید؟

**بله.**

کلید idempotency ارسال:

```text
groupId + ":" + senderDeviceId + ":" + clientMessageId
```

TTL حدود **۷ روز**.

### اگر کلاینت همان پیام را با همان `clientMessageId` دوباره بفرستد

مثلاً ack وسط قطع اینترنت گم شده و کلاینت retry می‌کند:

| رفتار | نتیجه |
|---|---|
| پیام جدید ذخیره می‌شود؟ | خیر |
| ack چه برمی‌گرداند؟ | همان `messageId` / `sentAtMs` / `epoch` قبلی |
| `userIds` | **خالی** |
| fan-out دوباره؟ | خیر — بقیه پیام را دوبار نمی‌بینند |

### توصیه به کلاینت

با همان `clientMessageId` دوباره بفرستید و با ack، وضعیت «در حال ارسال» را به همان `messageId` ببندید. پیام تکراری برای دیگران ساخته نمی‌شود.

---

## ۲. distributionهای `group:keys:put` را با roster فعلی چک می‌کنید؟

**خیر — فیلتر بر اساس roster انجام نمی‌شود.**

ولی قبل از نوشتن، **fence** چک می‌شود:

- `epoch`
- `participantMobileRevision`
- `participantWebRevision`

### سناریو: وسط put عضوی حذف شده و epoch بالا رفته

| حالت | رفتار سرور |
|---|---|
| fence دیگر match نیست | کل `group:keys:put` با `group:fence:mismatch` رد می‌شود |
| SKDM نوشته می‌شود؟ | خیر — هیچ distributionای upsert نمی‌شود |
| به عضو حذف‌شده می‌رسد؟ | خیر — برای put اصلاً live push ندارید |

اگر fence هنوز match باشد، همان distributionهای ارسالی (حتی برای غیرعضو) upsert می‌شوند.

### مسیر درست کلاینت بعد از mismatch

1. fence تازه بگیرید
2. در صورت نیاز devices/keys را refresh کنید
3. `group:keys:put` را دوباره بفرستید

---

## ۳. در `resyncRequired` دقیقاً چه کاری باید بکنیم؟

وقتی در `group:sync:started` (و در صورت نیاز در `group:sync:done`) مقدار `resyncRequired: true` می‌آید، یعنی cursor / `historyVersion` لوکال با پنجرهٔ دید سرور جور نیست (مثلاً clear، تغییر interval عضویت، یا version کهنه).

سرور اسکن را از `startCursor` (= floor قابل‌دید) شروع می‌کند، **نه** از cursor قبلی کلاینت.

### کار درست کلاینت

1. تاریخچهٔ لوکال همان گروه را پاک کنید (یا حداقل هرچه قبل از floor جدید است)
2. `historyVersion` فریم `group:sync:started` را ذخیره کنید
3. آیتم‌های همان استریم را اعمال کنید
4. اگر در `group:sync:done` مقدار `hasMore: true` بود، با `nextCursor` دوباره `group:sync` بزنید

### پیام‌های قبلی لوکال هنوز معتبرند؟

- پیام‌های **قبل از floor** دیگر معتبر نیستند
- ادامه دادن با cursor قدیمی **غلط** است
- رویکرد امن: وقتی `resyncRequired: true` است، تاریخچهٔ آن گروه را wipe کنید و از `startCursor` دوباره بسازید

---

## ۵. حداکثر تعداد آیتم در هر batch در `group:sync` چقدر است؟

**۱۰۰ آیتم در هر فریم `group:sync:batch`.**

مقدار سرور: `sync_batch_size = 100` (default).

سقف ۱۰۰تایی کلاینت با سرور هماهنگ است؛ batch بزرگ‌تر از ۱۰۰ از این مسیر نمی‌آید.

### آیا چند batch پشت‌سرهم می‌فرستید؟ (`hasMore`)

بله:

- در **یک درخواست** `group:sync` ممکن است چند فریم `group:sync:batch` پشت‌سرهم در همان استریم بیاید
- در `group:sync:done` اگر `hasMore: true` باشد، کلاینت باید با `nextCursor` دوباره `group:sync` بزند
- سقف اسکن خام هر گروه در یک round حدود **۵۰۰** ردیف است؛ بعد از آن هم ممکن است `hasMore` همچنان `true` بماند

نکته: بعد از hide/coalesce، تعداد آیتم قابل‌نمایش در یک batch می‌تواند کمتر از ۱۰۰ باشد، ولی بیشتر از ۱۰۰ نمی‌شود.

---

## ۶. `systemPayload` در سوکت به چه شکلی می‌آید؟

روی `group:sync:batch` فیلد `systemPayload` هست. GMS آن را به‌صورت `string` در proto می‌فرستد؛ Gateway آن را parse کرده و روی سوکت به‌صورت **object تو‌در‌تو** emit می‌کند.

| فیلد | نوع |
|---|---|
| `messageId` | string |
| `sentAtMs` | number |
| `messageType` | number (`4` برای system) |
| `senderUserId` | string |
| `senderDeviceId` | string |
| `epoch` | number |
| `ciphertext` | string (base64؛ برای system معمولاً `""`) |
| `targetMessageId` | string |
| `systemPayload` | object (برای type 4) یا `null` |

### واقعیت GMS vs Gateway

در GMS برای پیام سیستمی (type 4):

- محتوا داخل `system_payload` (string / JSON plaintext) است
- `ciphertext` خالی است
- معمولاً sender device خالی است

Gateway همان محتوا را روی سوکت به‌صورت object می‌فرستد (کلاینت دیگر `JSON.parse` لازم ندارد). ردیف‌های غیرسیستمی `systemPayload: null` دارند.

### منبع زندهٔ رویدادهای سیستمی

`group:state:changed` از Kafka `group.events` — برای live. تاریخچه/offline recovery از sync batch با `systemPayload`.

### شکل نمونهٔ `systemPayload` روی سوکت

```json
{
  "action": "members_added",
  "payload": {
    "userIds": ["018f0000-0000-7000-8000-0000000000aa"]
  }
}
```

نمونه‌های دیگر:

```json
{"action":"member_removed","payload":{"userId":"018f..."}}
{"action":"member_left","payload":{}}
{"action":"ownership_transferred","payload":{"newOwnerId":"018f..."}}
{"action":"member_role_changed","payload":{"userId":"018f...","fromRole":3,"toRole":2}}
{"action":"update_name","payload":{"name":"Team Name"}}
{"action":"update_description","payload":{}}
{"action":"group_deleted","payload":{}}
```

`action`های پایدار:

- `members_added`
- `member_removed`
- `member_left`
- `ownership_transferred`
- `member_role_changed`
- `update_name`
- `update_description`
- `group_deleted`

Actor در JSON نیست؛ همان `senderUserId` ردیف است (برای system معمولاً خالی).

---

## ۷. مقادیر `status` در `group:receipts:sync`

فرض کلاینت درست است:

| مقدار | معنی |
|---|---|
| `1` | delivered |
| `2` | read |

`0 = sent` فقط داخلی است و در این sync نمی‌آید.

---

## ۸. نوع `messageType` در `chat:group:new`

**رشته است:** `"1"`.

نمونه:

```json
{
  "groupId": "...",
  "messageId": "...",
  "messageType": "1",
  "senderUserId": "...",
  "senderDeviceId": "..."
}
```

تفاوت مهم با سوکت:

| مسیر | نوع `messageType` |
|---|---|
| push `chat:group:new` | رشته (`"1"`) |
| سوکت `group:receive:message` | عدد (`1`) |

---

## ۹. حذف دسته‌ای پیام همه‌یا‌هیچ است؟

### حذف برای همه — `group:delete:message` (۱..۳۰)

| حالت | رفتار |
|---|---|
| حتی یکی مال فرستنده نباشد | کل درخواست `ACCESS_DENIED` — **هیچ چیزی نوشته نمی‌شود** |
| بعضی id پیدا نشوند / body نباشند / system باشند | از دید سوکت: `group:message:notfound` — بدون ack و بدون fan-out |

نکته مهم: در لایه GMS ممکن است برای idهای معتبر tombstone زده شود؛ ولی gateway با هر fail، کل batch را به کلاینت fail نشان می‌دهد و live fan-out نمی‌کند.

### حذف برای خودم — `group:delete:message:me` (۱..۱۵)

وجود پیام چک نمی‌شود. همهٔ idهای ارسالی hide می‌شوند و ack می‌آید — **نه** all-or-nothing روی notfound.

---

## خلاصه سریع برای کلاینت

| موضوع | قرارداد |
|---|---|
| Retry ارسال | همان `clientMessageId` → dedupe؛ بدون duplicate fan-out |
| Keys put بعد از remove | معمولاً fence mismatch → کل put رد |
| `resyncRequired` | wipe تاریخچهٔ گروه + شروع از `startCursor` |
| Sync batch size | حداکثر ۱۰۰؛ چند batch در استریم + `hasMore` |
| System payload روی سوکت | فیلد جدا نیست؛ فعلاً gap در sync؛ زنده از `group:state:changed` |
| Receipt status | `1=delivered`, `2=read` |
| `chat:group:new.messageType` | رشته `"1"` |
| Delete for everyone | miss → notfound برای کلاینت؛ ownership fail → all-or-nothing |
| Delete for me | بدون چک وجود؛ همیشه ack روی idهای ارسالی |
