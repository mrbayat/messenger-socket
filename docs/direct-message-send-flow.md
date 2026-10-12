# معماری `DIRECT_MESSAGE_SEND` و سیستم `seq`

> هدف این سند: توضیح **دقیق پیاده‌سازی فعلی** (نه طراحی ایده‌آل) تا مبنای بازطراحی معماری باشد.
>
> **وضعیت: فاز ۱۳.** مسیر `DIRECT_MESSAGE_SEND` (فاز ۱)، `EDIT_DIRECT_MESSAGE` (فاز ۲، بخش ۶.۵)، `DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC` (فاز ۳، بخش ۶.۶)، `DIRECT_MESSAGE_DELETE_FOR_ME_SYNC` (فاز ۴، بخش ۶.۷)، `DIRECT_MESSAGE_DELETE_CHAT_SYNC` (فاز ۵، بخش ۶.۸)، `DIRECT_MESSAGE_CLEAR_SYNC` (فاز ۶، بخش ۶.۹)، `PIN_CHAT_SYNC` (فاز ۷، بخش ۶.۱۰)، `ARCHIVE_CHAT_SYNC` (فاز ۸، بخش ۶.۱۱)، `user:sync:contacts` (فاز ۹، بخش ۶.۱۲، از کافکا) و `SESSION_LOGOUT` (فاز ۱۰، بخش ۶.۱۳، از کافکا) با یک `AppendBatch` روی `device-event-store` persist می‌شوند و seq را از store می‌گیرند. مسیر قدیمی `eventdispatcher.DispatchToDevices` (Redis INCR + Kafka publish به `device-event-store`) در فاز ۱۱ **حذف شد**: `EmitAssigned` تنها مسیر emit است و dispatcher دیگر به Redis یا Kafka وابسته نیست. checkpoint هنگام disconnect (topic `device-check-point`) در فاز ۱۲ **حذف شد** (بخش ۸.۸). از فاز ۱۳ تصمیم replay در IDENTIFY فقط از store است (`LoadBatch` بعد از `lastDeviceEventSeq`) و شمارنده‌ی Redis نه نوشته می‌شود نه خوانده (بخش ۸.۷).

---

## ۱. خلاصه در چند خط

- کلاینت `DIRECT_MESSAGE_SEND` را با **یک ciphertext برای هر دستگاه** (حداکثر ۵ envelope) می‌فرستد.
- ترتیب کار در گیت‌وی:

```text
validate → block check → یک AppendBatch → اگر موفق بود: ack → emit موازی با seq برگشتی از store
```

- **یک RPC** (`AppendBatch`) همه‌ی مقصدها را یک‌جا persist می‌کند: دستگاه‌های گیرنده (`DIRECT_MESSAGE_DELIVERED`) و دستگاه‌های companion فرستنده (`DIRECT_MESSAGE_SYNC`). store برای هر ردیف `device_seq` را خودش می‌سازد و برمی‌گرداند.
- **ack** (`DIRECT_MESSAGE_SEND_RESPONSE`) فقط **بعد از** persist موفق فرستاده می‌شود. اگر `AppendBatch` شکست بخورد، ack موفق نمی‌رود و هیچ emit‌ای هم انجام نمی‌شود. کلاینت `INTERNAL_SERVER_ERROR` می‌گیرد و دوباره می‌فرستد.
- **برای این مسیر نه Redis INCR زده می‌شود، نه Kafka.**
- `deviceEventSeq` روی wire همان seqی است که store برای replay نگه داشته است.
- شکل wire کلاینت (`DIRECT_MESSAGE_SEND_RESPONSE`، `DIRECT_MESSAGE_DELIVERED`، `DIRECT_MESSAGE_SYNC`) **تغییری نکرده است**.
- دستگاهی که آفلاین بوده، در `IDENTIFY` مقدار `lastDeviceEventSeq` را می‌فرستد و رویدادهای جاافتاده با `DEVICE_EVENT_BATCH` / `DEVICE_SYNC_NEXT` از store (gRPC `LoadBatch`) replay می‌شوند. تصمیم «replay لازم است یا نه» هم با همان `LoadBatch` گرفته می‌شود: صفحه‌ی خالی یعنی دستگاه عقب نیست (بخش ۸.۷).

---

## ۲. نقشه‌ی فایل‌ها

| نقش | فایل |
|---|---|
| Handler ورودی | `internal/interfaces/socketio/handler/directchat/directmessagesend/handler.go` |
| Validator | `internal/application/service/directmessagevalidator/validator.go` |
| DTO ورودی | `internal/domain/chat/directmessage/` (`DirectChatMessagePayload`) |
| سازنده‌ی ack | `internal/application/service/directmessageresponse/builder.go` |
| **Orchestrator (persist + emit)** | `internal/application/service/directmessagesendpersist/service.go` |
| Receiver: targets + emit | `internal/application/service/directmessagedelivery/{dispatcher.go,wire.go}` |
| Sender-sync: targets + emit | `internal/application/service/directmessagesendersync/{dispatcher.go,wire.go}` |
| Edit: handler | `internal/interfaces/socketio/handler/directchat/editdirectmessage/handler.go` |
| **Edit: orchestrator (persist + emit)** | `internal/application/service/editdirectmessagepersist/service.go` |
| Edit: receiver / sender-sync (targets + emit) | `internal/application/service/{editdirectmessagedelivery,editdirectmessagesendersync}/{dispatcher.go,wire.go}` |
| Delete-for-everyone: handler | `internal/interfaces/socketio/handler/directchat/directmessagedeleteforeveryonesync/handler.go` |
| **Delete-for-everyone: orchestrator (persist + emit)** | `internal/application/service/directmessagedeleteforeveryonepersist/service.go` |
| Delete-for-everyone: targets + emit (هر دو سمت) | `internal/application/service/directmessagedeleteforeveryonesync/{dispatcher.go,wire.go}` |
| Delete-for-me: handler | `internal/interfaces/socketio/handler/directchat/directmessagedeleteformesync/handler.go` |
| **Delete-for-me: orchestrator (persist + emit)** | `internal/application/service/directmessagedeleteformepersist/service.go` |
| Delete-for-me: targets + emit (فقط companionها) | `internal/application/service/directmessagedeleteformesync/{dispatcher.go,wire.go}` |
| Delete-chat: handler | `internal/interfaces/socketio/handler/directchat/directmessagedeletechatsync/handler.go` |
| **Delete-chat: orchestrator (persist + emit)** | `internal/application/service/directmessagedeletechatpersist/service.go` |
| Delete-chat: targets + emit (فقط companionها) | `internal/application/service/directmessagedeletechatsync/{dispatcher.go,wire.go}` |
| Clear: handler | `internal/interfaces/socketio/handler/directchat/directmessageclearsync/handler.go` |
| **Clear: orchestrator (persist + emit)** | `internal/application/service/directmessageclearpersist/service.go` |
| Clear: targets + emit (فقط companionها) | `internal/application/service/directmessageclearsync/{dispatcher.go,wire.go}` |
| Pin: handler | `internal/interfaces/socketio/handler/directchat/pinchatsync/handler.go` (دامین: `internal/domain/chat/pinchat`) |
| **Pin: orchestrator (persist + emit)** | `internal/application/service/pinchatsyncpersist/service.go` |
| Pin: targets + emit (فقط companionها) | `internal/application/service/pinchatsync/{dispatcher.go,wire.go}` |
| Archive: handler | `internal/interfaces/socketio/handler/directchat/archivechatsync/handler.go` (دامین: `internal/domain/chat/archivechat`) |
| **Archive: orchestrator (persist + emit)** | `internal/application/service/archivechatsyncpersist/service.go` |
| Archive: targets + emit (فقط companionها) | `internal/application/service/archivechatsync/{dispatcher.go,wire.go}` |
| Contacts: هندلر کافکا (`user-contacts-updated`) | `internal/application/messaging/usercontactsupdated/handler.go` |
| **Contacts: resolve + persist + emit** | `internal/application/service/usersynccontacts/{service.go,wire.go}` (پورت: `internal/domain/contact.SyncFanOut`) |
| Logout: هندلر کافکا (`user.sessions.logout_requested`) | `internal/application/messaging/usersessionslogoutrequested/handler.go` |
| **Logout: persist + emit + nudge** | `internal/application/service/sessionlogout/{service.go,wire.go}` (پورت: `internal/domain/session.LogoutFanOut`) |
| Call incoming: handler (`call:start`) | `internal/interfaces/socketio/handler/call/callstart/handler.go` |
| **Call incoming: orchestrator (persist + emit)** | `internal/application/service/callincomingpersist/{service.go,wire.go}` (یک ردیف با `event_type` = `call:incoming:offline` برای هر `receiverDeviceID` از envelopeها؛ event روی سوکت `call:incoming` و در `DEVICE_EVENT_BATCH` `call:incoming:offline` است) |
| Emit با seq ازپیش‌تعیین‌شده | `internal/application/service/eventdispatcher/dispatcher.go` (`EmitAssigned`؛ برای emit تک‌کاربره `EmitAssignedTargets`) |
| AppendBatch مشترک (یک RPC + چک طول و `deviceId` به ترتیب) | `internal/application/service/deviceeventappend/correlate.go` (`Correlate`) |
| قرارداد proto | `proto/device_event_store/v1/device_event_store.proto` (`AppendBatch`، `LoadBatch`) |
| پورت store | `internal/application/port/device_event_store_client.go` |
| شکل‌های domain برای append | `internal/domain/deviceeventstore/append.go` |
| کلاینت gRPC | `internal/infrastructure/grpc/client/device_event_store/client.go` |
| سیاست retry برای هر RPC | `internal/infrastructure/grpc/method/idempotency.go` |
| Push notification | `internal/application/service/directmessagenotification/` |
| Replay | `internal/application/service/devicereplay/service.go` |
| Sync orchestration | `internal/application/service/devicesync/service.go` |
| رجیستری transformer برای replay | `cmd/gateway/providers.go` (`provideWireTransformerRegistry`) |
| `DEVICE_SYNC_NEXT` | `internal/interfaces/socketio/handler/syncdevice/devicesyncnext/handler.go` |
| hook در IDENTIFY | `internal/interfaces/socketio/identify/identify.go` |
| Routing | `internal/application/routing/dispatcher/dispatcher.go` (`RouteToDevice`) |
---

## ۳. قرارداد Wire (بدون تغییر برای کلاینت)

### ۳.۱ ورودی: `DIRECT_MESSAGE_SEND` (کلاینت ← سرور)

```json
{
  "messageId": "<uuidv7 کلاینت>",
  "messageType": "text | ...",
  "replyToMessageId": "<uuidv7>?",
  "isForward": false,
  "chatId": "<chatId>",
  "timestamp": 1730000000000,
  "receiverUserId": "<uuidv7>",
  "envelopes": [
    { "isSenderCompanion": false, "deviceId": "<uuidv7 دستگاه گیرنده>", "ciphertext": "<base64>" },
    { "isSenderCompanion": true,  "deviceId": "<uuidv7 دستگاه دیگر فرستنده>", "ciphertext": "<base64>" }
  ]
}
```

- `isSenderCompanion=false` یعنی این envelope برای یکی از دستگاه‌های **گیرنده** است.
- `isSenderCompanion=true` یعنی برای یکی از دستگاه‌های **دیگرِ خودِ فرستنده** است.
- سرور لیست دستگاه‌ها را **خودش حساب نمی‌کند**. هر دستگاهی که کلاینت envelope برایش بفرستد، همان مقصد است.
- `messageId` کلاینت همان `clientMessageId` است و **پیشوند کلید idempotency** هم هست. کلاینت باید در resend همان مقدار را بفرستد.

### ۳.۲ Ack: `DIRECT_MESSAGE_SEND_RESPONSE` (فقط به همان socket فرستنده)

```json
{ "event": "DIRECT_MESSAGE_SEND_RESPONSE", "status": "success",
  "data": { "chatId": "...", "messageId": "<UUIDv7 سرور>", "clientMessageId": "<messageId کلاینت>", "canSeen": true } }
```

- **فقط بعد از `AppendBatch` موفق** فرستاده می‌شود. ack موفق یعنی پیام durable شده است.
- `messageId` را **سرور** می‌سازد (`ids.NewMessageID()`).
- با `EmitLocal` می‌رود و `deviceEventSeq` ندارد. دستگاه فرستنده (originating) هیچ ردیف persist‌شده‌ای نمی‌گیرد.

### ۳.۳ گیرنده: `DIRECT_MESSAGE_DELIVERED`

```json
{ "event": "DIRECT_MESSAGE_DELIVERED", "status": "success",
  "data": { "deviceEventSeq": 42, "messageId": "...", "messageType": "...", "replyToMessageId": "...?",
            "isForward": false, "chatId": "...", "timestamp": <serverTimestamp>, "receiverUserId": "...",
            "senderUserId": "...", "senderDeviceId": "...", "displayName": "...?", "ciphertext": "..." } }
```

`deviceEventSeq` = همان `device_seq` که `AppendBatch` برای این دستگاه برگردانده است.

### ۳.۴ دستگاه‌های دیگر فرستنده: `DIRECT_MESSAGE_SYNC`

همان فیلدهای بالا، **بدون** `displayName` و **به‌علاوه‌ی** `canSeen`. `deviceEventSeq` از store می‌آید.

> `timestamp` خروجی همیشه **زمان سرور** است (`time.Now().UnixMilli()` در handler). `timestamp` کلاینت فقط در validation چک می‌شود (≠ 0) و بعد دور ریخته می‌شود.

---

## ۴. جریان کامل (sequence diagram)

```mermaid
sequenceDiagram
    autonumber
    participant S as دستگاه فرستنده (A1)
    participant H as Handler (directmessagesend)
    participant B as UserBlockService
    participant P as directmessagesendpersist
    participant ST as device-event-store (gRPC)
    participant ED as eventdispatcher.EmitAssigned
    participant RT as Directed Routing
    participant RX as دستگاه‌های گیرنده (B1,B2)
    participant A2 as دستگاه دیگر فرستنده (A2)
    participant N as Notification Processor

    S->>H: DIRECT_MESSAGE_SEND
    H->>H: decode + validate (3 لایه)
    H->>H: session(socketID) → userId, deviceId, displayName
    H->>H: Build ack (messageId=UUIDv7 سرور, canSeen=true) + serverTimestamp
    H->>B: IsBlocked(receiver, sender)  [fail-open]
    Note over H: blocked → canSeen=false و هیچ ردیف گیرنده‌ای ساخته نمی‌شود

    H->>P: Persist(input)
    alt هیچ target معتبری نیست
        P-->>H: Persisted{} (بدون RPC)
    else
        P->>ST: AppendBatch([B1 DELIVERED, B2 DELIVERED, A2 SYNC])
        alt خطا یا پاسخ ناهماهنگ
            ST-->>P: error
            P-->>H: error
            H-->>S: INTERNAL_SERVER_ERROR (از طریق WithErrorRecovery)
            Note over H,S: نه ack موفق، نه emit، نه notification
        else موفق
            ST-->>P: [{B1,42},{B2,17},{A2,100}] به ترتیب entries
        end
    end

    H->>S: ack (canSeen)
    H->>P: Emit(persisted)
    par گیرنده‌ها (اگر blocked نباشد)
        P->>ED: EmitAssigned([B1,B2], DELIVERED, seqs)
        ED->>RT: RouteToDevice(B1/B2)
        RT->>RX: DIRECT_MESSAGE_DELIVERED{deviceEventSeq از store}
    and companionها
        P->>ED: EmitAssigned([A2], SYNC, seqs)
        ED->>RT: RouteToDevice(A2)
        RT->>A2: DIRECT_MESSAGE_SYNC{deviceEventSeq, canSeen}
    end
    opt فقط اگر blocked نباشد
        H->>N: Process (async روی AsyncRunner)
    end
```

---

## ۵. Handler گام‌به‌گام

1. **Decode**: آرگومان اول می‌تواند string، `[]byte` یا object باشد. اگر decode شکست بخورد ← `BAD_REQUEST`.
2. **Validate** (سه لایه، در `directmessagevalidator`):
   - **لایه‌ی ۱ (فیلدهای مشترک):**
     - `messageId`، `receiverUserId` و (اگر باشد) `replyToMessageId` باید uuidv7 باشند.
     - `messageType` باید جزو enum باشد.
     - `chatid.Validate`.
     - `timestamp != 0`.
   - **لایه‌ی ۲ (envelopeها):**
     - تعداد بین ۱ و ۵.
     - `deviceId` هر envelope uuidv7 باشد.
     - `ciphertext` غیرخالی، حداکثر 65536 و base64 باشد.
   - **لایه‌ی ۳:** strategyهای per-type. هر ۹ مورد فعلاً stub هستند.
   - هر خطا ← `BAD_REQUEST`.
3. **Session**: `UserID`، `DeviceID` و `DisplayName` از session ذخیره‌شده‌ی socket خوانده می‌شوند، هرگز از payload.
4. **ساخت ack**: `messageId` و `timestamp` ِ سرور از `directmessageid.Assign`: برای resend ِ همان `clientMessageId` همان مقدار قبلی برمی‌گردد (بخش ۶ ِ `chat-state-integration.md`). ack همچنین `clientMessageId` و `canSeen=true` دارد.
5. **`serverTimestamp`** = همان `TimestampMs` ِ برگشته از `Assign` (نه `time.Now()`)، تا resend همان timestamp ِ ردیف‌های ذخیره‌شده را داشته باشد.
6. **Block check**: `IsBlocked(receiverUserId, senderUserId)` یعنی «آیا گیرنده فرستنده را block کرده؟». **fail-open** است. اگر blocked باشد ← `canSeen=false`.
7. **Persist** (`directmessagesendpersist.Persist`): یک `AppendBatch` برای همه‌ی targetها (بخش ۶). خطا ← handler خطا برمی‌گرداند و wrapper پیام `INTERNAL_SERVER_ERROR` می‌فرستد. جزئیات gRPC به کلاینت نمی‌رسد.
8. **Ack**: `EmitLocal(ack)` به socket فرستنده.
9. **Emit** (`directmessagesendpersist.Emit`): emit گیرنده‌ها و companionها **موازی** است و منتظر هر دو می‌ماند. best-effort است، چون رویدادها durable هستند و replay جبران می‌کند. حتی اگر ack شکست بخورد، emit انجام می‌شود.
10. **فقط در حالت non-blocked:** `notification.Process` (async) و `metrickit.MessageSent`.

    در حالت non-blocked، بعد از ack و emit و پیش از `notification.Process`، رویداد `chat-message-new` هم inline publish می‌شود (best-effort، با timeout ِ ۲s) تا unread ِ گیرنده بالا برود.
11. اگر ack شکست خورده باشد، در انتها خطا برمی‌گردد ← `INTERNAL_SERVER_ERROR`.

### شاخه‌ی Block

- برای گیرنده **ردیف و emit ساخته نمی‌شود**.
- برای companionها ردیف `DIRECT_MESSAGE_SYNC` با `canSeen=false` persist می‌شود.
- ack با `canSeen=false` می‌رود و فقط `DIRECT_MESSAGE_SYNC` emit می‌شود. notification فرستاده نمی‌شود.
- اگر companion‌ای نباشد: **RPC زده نمی‌شود** و فقط ack با `canSeen=false` می‌رود.

---

## ۶. Orchestrator: `directmessagesendpersist`

### ۶.۱ چه ردیف‌هایی persist می‌شوند

target‌ها را دو پکیج می‌سازند: `directmessagedelivery.Targets` و `directmessagesendersync.Targets`. این دو پکیج فقط payload، transformer و emit را دارند و دیگر `DispatchToDevices` را صدا نمی‌زنند.

**گیرنده** (`IsSenderCompanion=false`، `deviceId` و `ciphertext` غیرخالی، فقط اگر blocked نباشد):

| فیلد | مقدار |
|---|---|
| `device_id` | `envelope.deviceId` |
| `user_id` | `receiverUserId` |
| `event_type` | `DIRECT_MESSAGE_DELIVERED` |
| `payload` | `json.Marshal(DirectMessageDeliveredPayload)` |
| `idempotency_key` | `{clientMessageId}:{deviceId}:DIRECT_MESSAGE_DELIVERED` |

**companion** (`IsSenderCompanion=true`، غیرخالی، **به‌جز originating device**):

| فیلد | مقدار |
|---|---|
| `device_id` | `envelope.deviceId` |
| `user_id` | `senderUserId` |
| `event_type` | `DIRECT_MESSAGE_SYNC` |
| `payload` | `json.Marshal(DirectMessageSyncPayload)` (با `canSeen`) |
| `idempotency_key` | `{clientMessageId}:{deviceId}:DIRECT_MESSAGE_SYNC` |

- ترتیب entries: اول گیرنده‌ها به ترتیب envelope، بعد companionها.
- `payload` همان JSON struct **داخلی** است که decoderهای replay در `directmessagedelivery/wire.go` و `directmessagesendersync/wire.go` می‌فهمند. envelope wire یعنی `{event,status,data}` **ذخیره نمی‌شود** و `deviceEventSeq` هم داخل payload نیست.
- اگر یک `deviceId` در یک نقش تکرار شود، **اولین envelope** نگه داشته می‌شود تا هر دستگاه دقیقاً یک ردیف و یک کلید داشته باشد.
- اگر یک `deviceId` هم گیرنده باشد و هم companion (که نباید پیش بیاید)، دو entry با event_type و کلید متفاوت ساخته می‌شود.
- اگر هیچ entry‌ای نباشد ← RPC زده نمی‌شود.

### ۶.۲ پاسخ `AppendBatch`

- طبق قرارداد، پاسخ به **همان ترتیب entries** است. match بر اساس **ایندکس آرایه** انجام می‌شود، نه فقط `device_id`.
- اگر طول پاسخ با طول درخواست برابر نباشد ← خطا.
- اگر `device_id` در ایندکس i با entry i یکی نباشد ← خطا.
- در هر دو حالت ack موفق و emit انجام نمی‌شود.
- seq هر ردیف روی `Target.Seq` ثبت می‌شود و بعد `EmitAssigned` همان را به‌عنوان `deviceEventSeq` می‌فرستد.

### ۶.۳ Idempotency و retry

- کلید `{clientMessageId}:{deviceId}:{eventType}` است. `clientMessageId` همان `messageId` کلاینت است و در resend ثابت می‌ماند، پس store ردیف تکراری نمی‌سازد.
- `idempotency_key` در قرارداد store **اختیاری** مانده است و فقط send آن را پر می‌کند.
- interceptor retry در گیت‌وی، `AppendBatch` را **non-idempotent** حساب می‌کند (`method/idempotency.go`). یعنی فقط روی `Unavailable` retry می‌شود، چون کلید برای callerهای دیگر اختیاری است. resend سمت کلاینت با همان کلیدها امن است.

### ۶.۴ Emit (`eventdispatcher.EmitAssigned`)

- تنها متد emit روی `eventdispatcher.Service` است (`DispatchToDevices` در فاز ۱۱ حذف شد). `NewService` فقط routing Dispatcher را می‌گیرد.
- **INCR نمی‌زند و به Kafka publish نمی‌کند**؛ اصلاً به Redis یا Kafka وابستگی ندارد.
- برای هر دستگاه یک envelope با `DeviceSeq` ورودی می‌سازد و همان `Transformer` و `RouteToDevice` قبلی را اجرا می‌کند. اگر `userID` خالی باشد، route نمی‌شود.
- هر دستگاه goroutine خودش را دارد. فراخوانی گیرنده‌ها و companionها هم در `directmessagesendpersist.Emit` موازی است. sender-sync دیگر پشت `Wait` گیرنده‌ها نمی‌ماند.

### ۶.۵ `EDIT_DIRECT_MESSAGE` (فاز ۲)

edit دقیقاً همین الگو را دارد و از orchestrator جدای `editdirectmessagepersist` استفاده می‌کند:

```text
validate → block check → یک AppendBatch → اگر موفق بود: ack → emit موازی با seq برگشتی از store
```

- **edit هم persist-اول است.** ack (`EDIT_DIRECT_MESSAGE_RESPONSE`، همان `{chatId, messageId}` کلاینت، بدون id جدید) فقط بعد از `AppendBatch` موفق می‌رود. شکست store ⇒ `INTERNAL_SERVER_ERROR`، بدون ack موفق و بدون emit.
- **بدون idempotency key.** `idempotency_key` برای همه‌ی ردیف‌های edit خالی است. تکرار درخواست، یا retry کلاینت بعد از خطا، **عمداً ردیف و seq تازه** می‌سازد. کلید send به edit ربطی ندارد.
- برای این مسیر هم نه Redis INCR زده می‌شود، نه Kafka.

| نقش | شرط | `user_id` | `event_type` (store) | wire |
|---|---|---|---|---|
| گیرنده | `IsSenderCompanion=false`، فقط وقتی block نیست | گیرنده | `DIRECT_MESSAGE_EDITED` | `EDIT_DIRECT_MESSAGE` (با `senderUserId`) |
| companion | `IsSenderCompanion=true`، به‌جز originating | فرستنده | `EDIT_DIRECT_MESSAGE_SYNC` | `EDIT_DIRECT_MESSAGE_SYNC` (بدون `senderUserId`) |

- `event_type` در store enum داخلی substrate است، **نه** اسم wire گیرنده. رجیستری replay روی `DIRECT_MESSAGE_EDITED` ثبت شده است.
- payload هر دو نقش JSON همان `deviceevent.DirectMessageEditedPayload` است، نه envelope `{event,status,data}`.
- block ⇒ فقط ردیف‌های companion. اگر companionی نماند، RPC زده نمی‌شود و فقط ack می‌رود. ack در هر دو حالت یکسان است تا block لو نرود.
- deviceId تکراری در یک نقش ⇒ فقط اولی persist می‌شود. پاسخ با ایندکس تطبیق داده می‌شود و طول یا `device_id` ناجور خطاست.
- retry interceptor برای `AppendBatch` فقط روی `Unavailable` است. چون edit کلید ندارد، در حالت نادری که درخواست واقعاً به store رسیده باشد، این retry هم یک ردیف اضافه می‌سازد که برای edit پذیرفته است.

### ۶.۶ `DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC` (فاز ۳)

همان الگوی edit، با orchestrator جدای `directmessagedeleteforeveryonepersist`:

```text
validate → session → یک AppendBatch → اگر موفق بود: ack {chatId} → emit با seq برگشتی از store
```

- **persist قبل از ack.** ack (`DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC_ACK` با `{chatId}`) فقط بعد از `AppendBatch` موفق می‌رود. شکست store ⇒ `INTERNAL_SERVER_ERROR`، بدون ack موفق و بدون emit tombstone. شکست خود ack بعد از persist هم حالا خطا برمی‌گرداند (قبلاً فقط warn بود).
- **بدون idempotency key.** retry یعنی tombstone دوباره با seq تازه. کلاینت می‌تواند برای همان chat/ciphertext آخرین `deviceEventSeq` را نگه دارد.
- **block check ندارد** (مثل قبل).
- نه Redis INCR، نه Kafka.

| نقش | شرط | `user_id` | `event_type` (store) |
|---|---|---|---|
| گیرنده | `isSenderCompanion=false`، `receiverId` غیرخالی | `receiverId` payload | `DIRECT_MESSAGE_DELETED_FOR_EVERYONE` |
| companion | `isSenderCompanion=true`، به‌جز originating | کاربر session | `DIRECT_MESSAGE_DELETED_FOR_EVERYONE` |

- **یک** `event_type` و **یک** wire (`DIRECT_MESSAGE_DELETED_FOR_EVERYONE` با `{deviceEventSeq, chatId, ciphertext, senderId, senderDeviceId}`) برای هر دو سمت. `isSenderCompanion` فقط سمت سرور است.
- payload ذخیره‌شده JSON همان `DirectMessageDeletedForEveryonePayload` است (`ChatID`، `SenderID` = کاربر session، `SenderDeviceID` = دستگاه originating، `Ciphertext`).
- حذف originating **فقط** برای companion است. گیرنده‌ای که همان رشته‌ی deviceId را دارد حذف نمی‌شود، چون deviceId per-user است.
- entry با deviceId یا ciphertext خالی، یا بدون user (companion بدون session user، گیرنده بدون `receiverId`) رد می‌شود. اگر مقصدی نماند، RPC زده نمی‌شود و فقط ack می‌رود.
- تکرار یک جفت (user، deviceId) ⇒ فقط اولی persist می‌شود. یک گیرنده و یک companion با deviceId یکسان دو دستگاه متفاوت‌اند و هر دو persist می‌شوند.
- پاسخ با ایندکس تطبیق داده می‌شود و طول یا `device_id` ناجور خطاست.
- emit با `DeviceUserIDs` per-device انجام می‌شود (هر دستگاه با user خودش route می‌شود). فقط اگر گیرنده و companion deviceId یکسان داشته باشند، emit در دو فراخوانی موازی `EmitAssigned` شکسته می‌شود، چون mapهای `EmitAssigned` روی deviceId کلید دارند.

### ۶.۷ `DIRECT_MESSAGE_DELETE_FOR_ME_SYNC` (فاز ۴)

همان الگوی delete-for-everyone، با orchestrator جدای `directmessagedeleteformepersist`. گیرنده‌ی چت در این event نیست و فقط دستگاه‌های دیگر خود کاربر (companionها) مقصدند:

```text
validate → session → یک AppendBatch → اگر موفق بود: ack {chatId} → emit با seq برگشتی از store
```

- **persist قبل از ack.** ack (`DIRECT_MESSAGE_DELETE_FOR_ME_SYNC_ACK` با `{chatId}`) فقط بعد از `AppendBatch` موفق می‌رود. شکست store یا پاسخ ناجور ⇒ `INTERNAL_SERVER_ERROR`، بدون ack موفق و بدون emit. شکست خود ack بعد از persist هم حالا خطا برمی‌گرداند (قبلاً فقط warn بود).
- **بدون idempotency key.** retry یعنی ردیف تازه با seq تازه (dedupe نداریم).
- **block check ندارد** (مثل قبل).
- نه Redis INCR، نه Kafka.

| نقش | شرط | `user_id` | `event_type` (store) |
|---|---|---|---|
| companion | هر entry در `messages`، به‌جز originating | کاربر session | `DIRECT_MESSAGE_DELETED_FOR_ME` |

- `user_id` همیشه کاربر session است. اگر session user خالی باشد هیچ مقصدی ساخته نمی‌شود (مسیر قدیم هم برای user خالی چیزی route/publish نمی‌کرد).
- payload ذخیره‌شده JSON همان `DirectMessageDeletedForMePayload` است (`ChatID`، `SenderDeviceID` = دستگاه originating، `Ciphertext`). wire تغییری نکرده: `DIRECT_MESSAGE_DELETED_FOR_ME` با `{deviceEventSeq, chatId, ciphertext, senderDeviceId}`.
- entry با `deviceId == session.DeviceID` (originating)، یا deviceId یا ciphertext خالی، رد می‌شود. اگر مقصدی نماند، RPC زده نمی‌شود و فقط ack می‌رود.
- تکرار deviceId ⇒ فقط اولی persist می‌شود.
- پاسخ با ایندکس تطبیق داده می‌شود و طول یا `device_id` ناجور خطاست.
- emit با `UniformDeviceUserIDs(..., session.UserID)` انجام می‌شود، چون همه‌ی مقصدها مال یک کاربرند.

### ۶.۸ `DIRECT_MESSAGE_DELETE_CHAT_SYNC` (فاز ۵)

همان الگوی delete-for-me، با orchestrator جدای `directmessagedeletechatpersist`. inbound یک object است: `{ chatId, messages: [{deviceId, ciphertext}, ...] }` و `chatId` اجباری است. ack خالی است (`{}`) و payload ذخیره‌شده/emit‌شده `chatId` ندارد چون chat داخل ciphertext است:

```text
validate → session → DeleteChatState(user, chatId) → اگر messages خالی: فقط ack {}
                                                  → وگرنه یک AppendBatch → اگر موفق بود: ack {} → emit با seq برگشتی از store
```

- **اول `DeleteChatState`.** state این chat برای کاربر از cache و storage در `message-state-service` پاک می‌شود. شکست ⇒ `INTERNAL_SERVER_ERROR`، بدون ack، بدون persist، بدون emit. chat از قبل پاک‌شده موفقیت است، پس retry امن است (در retry interceptor هم idempotent ثبت شده).
- **persist قبل از ack.** ack (`DIRECT_MESSAGE_DELETE_CHAT_SYNC_ACK` با `{}`) فقط بعد از `AppendBatch` موفق می‌رود. شکست store یا پاسخ ناجور ⇒ `INTERNAL_SERVER_ERROR`، بدون ack موفق و بدون emit. شکست خود ack بعد از persist هم حالا خطا برمی‌گرداند (قبلاً فقط warn بود).
- **`messages` خالی معتبر است.** `[]` یا `null` ⇒ بعد از `DeleteChatState` نه `Persist`، نه `AppendBatch`، نه emit (پس seq هم ست نمی‌شود)؛ فقط ack `{}` می‌رود.
- **بدون idempotency key.** retry یعنی ردیف تازه با seq تازه (dedupe نداریم).
- **`chatId` فقط روی inbound** است؛ ack، wire و store آن را ندارند. قرارداد کلاینت عوض شده (قبلاً آرایه‌ی سطح‌بالا بود).
- **block check ندارد** (مثل قبل).
- نه Redis INCR، نه Kafka.

| نقش | شرط | `user_id` | `event_type` (store) |
|---|---|---|---|
| companion | هر آیتم آرایه، به‌جز originating | کاربر session | `DIRECT_MESSAGE_CHAT_DELETED` |

- `user_id` همیشه کاربر session است. اگر session user خالی باشد هیچ مقصدی ساخته نمی‌شود.
- payload ذخیره‌شده JSON همان `DirectMessageChatDeletedPayload` است (`SenderDeviceID` = دستگاه originating، `Ciphertext`). wire تغییری نکرده: `DIRECT_MESSAGE_CHAT_DELETED` با `{deviceEventSeq, ciphertext, senderDeviceId}`.
- آیتم با `deviceId == session.DeviceID` (originating)، یا deviceId یا ciphertext خالی، رد می‌شود. اگر مقصدی نماند، RPC زده نمی‌شود و فقط ack `{}` می‌رود.
- تکرار deviceId ⇒ فقط اولی persist می‌شود.
- پاسخ با ایندکس تطبیق داده می‌شود و طول یا `device_id` ناجور خطاست.
- emit با `UniformDeviceUserIDs(..., session.UserID)` انجام می‌شود.

### ۶.۹ `DIRECT_MESSAGE_CLEAR_SYNC` (فاز ۶)

همان الگوی delete-chat (inbound object `{ chatId, messages: [{deviceId, ciphertext}, ...] }` با `chatId` اجباری، ack خالی `{}`) با orchestrator جدای `directmessageclearpersist`:

```text
validate → session → DeleteChatState(user, chatId) → اگر messages خالی: فقط ack {}
                                                  → وگرنه یک clearedAt برای کل batch → یک AppendBatch → اگر موفق بود: ack {} → emit با seq برگشتی از store
```

- **اول `DeleteChatState`** (مثل delete-chat). شکست ⇒ `INTERNAL_SERVER_ERROR`، بدون ack، بدون persist، بدون emit. retry امن است.
- **`messages` خالی معتبر است.** `[]` یا `null` ⇒ بعد از `DeleteChatState` نه `Persist`، نه `AppendBatch`، نه emit (پس seq ست نمی‌شود)؛ فقط ack `{}`.

**دو اسم متفاوت، عمداً:**

| لایه | رشته |
|---|---|
| inbound، ack (`…_ACK`) و `event` روی wire | `DIRECT_MESSAGE_CLEAR_SYNC` |
| `event_type` در store / substrate و کلید registry برای replay | `DIRECT_MESSAGE_CLEARED` (`EventTypeDirectMessageCleared`) |

- **persist قبل از ack.** ack (`DIRECT_MESSAGE_CLEAR_SYNC_ACK` با `{}`) فقط بعد از `AppendBatch` موفق می‌رود. شکست store یا پاسخ ناجور ⇒ `INTERNAL_SERVER_ERROR`، بدون ack موفق و بدون emit. شکست خود ack بعد از persist هم حالا خطا برمی‌گرداند (قبلاً فقط warn بود).
- **بدون idempotency key.** retry یعنی ردیف تازه با seq تازه (و `clearedAt` تازه).
- **`chatId` فقط روی inbound** است؛ ack، wire و store آن را ندارند (قبلاً inbound آرایه‌ی سطح‌بالا بود). **block check ندارد.** نه Redis INCR، نه Kafka.
- payload ذخیره‌شده JSON همان `DirectMessageClearedPayload` است: `{senderDeviceId, ciphertext, clearedAt}`. `clearedAt` یک `UnixMilli` واحد برای همه‌ی ردیف‌های یک درخواست است و **فقط در store** می‌ماند. transformer آن را روی wire نمی‌فرستد، پس wire همان سه فیلد قبلی است: `{deviceEventSeq, senderDeviceId, ciphertext}` (در realtime و replay یکسان).
- `user_id` همیشه کاربر session است. اگر session user خالی باشد هیچ مقصدی ساخته نمی‌شود.
- آیتم originating و آیتم با deviceId یا ciphertext خالی رد می‌شود. اگر مقصدی نماند، RPC زده نمی‌شود و فقط ack `{}` می‌رود.
- تکرار deviceId ⇒ فقط اولی persist می‌شود. پاسخ با ایندکس تطبیق داده می‌شود و ناجوری خطاست.
- emit با `UniformDeviceUserIDs(..., session.UserID)` انجام می‌شود.

### ۶.۱۰ `PIN_CHAT_SYNC` (فاز ۷)

کپی clear با orchestrator جدای `pinchatsyncpersist` (دامین در `pinchat`، نه `directmessage`). inbound آرایه‌ی سطح‌بالا بدون `chatId` است و ack خالی `{}`:

```text
validate → session → یک pinnedAt برای کل batch → یک AppendBatch → اگر موفق بود: ack {} → emit با seq برگشتی از store
```

- **برخلاف clear، یک اسم:** inbound، `event_type` در store (`deviceevent.EventTypeChatPinned`) و `event` روی wire همه `PIN_CHAT_SYNC` هستند. ack هم `PIN_CHAT_SYNC_ACK` است.
- **persist قبل از ack.** شکست store یا پاسخ ناجور ⇒ `INTERNAL_SERVER_ERROR`، بدون ack موفق و بدون emit. شکست خود ack بعد از persist هم حالا خطا برمی‌گرداند (قبلاً فقط warn بود).
- **بدون idempotency key.** retry یعنی ردیف تازه با seq تازه (و `pinnedAt` تازه).
- **بدون `chatId`.** **block check ندارد.** نه Redis INCR، نه Kafka.
- payload ذخیره‌شده JSON همان `ChatPinnedPayload` است: `{senderDeviceId, ciphertext, pinnedAt}`. `pinnedAt` یک `UnixMilli` واحد برای همه‌ی ردیف‌های یک درخواست است و **فقط در store** می‌ماند. wire همان سه فیلد است: `{deviceEventSeq, senderDeviceId, ciphertext}` (در realtime و replay یکسان).
- `user_id` همیشه کاربر session است. اگر session user خالی باشد هیچ مقصدی ساخته نمی‌شود.
- آیتم originating و آیتم با deviceId یا ciphertext خالی رد می‌شود. اگر مقصدی نماند، RPC زده نمی‌شود و فقط ack `{}` می‌رود.
- تکرار deviceId ⇒ فقط اولی persist می‌شود. پاسخ با ایندکس تطبیق داده می‌شود و ناجوری خطاست.
- emit با `UniformDeviceUserIDs(..., session.UserID)` انجام می‌شود.

### ۶.۱۱ `ARCHIVE_CHAT_SYNC` (فاز ۸)

کپی pin با orchestrator جدای `archivechatsyncpersist` (دامین در `archivechat`). inbound آرایه‌ی سطح‌بالا بدون `chatId` است و ack خالی `{}`:

```text
validate → session → یک archivedAt برای کل batch → یک AppendBatch → اگر موفق بود: ack {} → emit با seq برگشتی از store
```

- **یک اسم:** inbound، `event_type` در store (`deviceevent.EventTypeChatArchived`) و `event` روی wire همه `ARCHIVE_CHAT_SYNC` هستند. ack هم `ARCHIVE_CHAT_SYNC_ACK` است.
- **persist قبل از ack.** شکست store یا پاسخ ناجور ⇒ `INTERNAL_SERVER_ERROR`، بدون ack موفق و بدون emit. شکست خود ack بعد از persist هم حالا خطا برمی‌گرداند (emit قبلش انجام می‌شود).
- **بدون idempotency key.** retry یعنی ردیف تازه با seq تازه (و `archivedAt` تازه).
- **بدون `chatId`.** **block check ندارد.** نه Redis INCR، نه Kafka.
- payload ذخیره‌شده JSON همان `ChatArchivedPayload` است: `{senderDeviceId, ciphertext, archivedAt}`. `archivedAt` یک `UnixMilli` واحد برای همه‌ی ردیف‌های یک درخواست است و **فقط در store** می‌ماند. wire همان سه فیلد است: `{deviceEventSeq, senderDeviceId, ciphertext}` (در realtime و replay یکسان).
- `user_id` همیشه کاربر session است. اگر session user خالی باشد هیچ مقصدی ساخته نمی‌شود.
- آیتم originating و آیتم با deviceId یا ciphertext خالی رد می‌شود. اگر مقصدی نماند، RPC زده نمی‌شود و فقط ack `{}` می‌رود.
- تکرار deviceId ⇒ فقط اولی persist می‌شود. پاسخ با ایندکس تطبیق داده می‌شود و ناجوری خطاست.
- emit با `UniformDeviceUserIDs(..., session.UserID)` انجام می‌شود.

### ۶.۱۲ `user:sync:contacts` (فاز ۹)

این event از سوکت نمی‌آید. trigger آن topic کافکای `user-contacts-updated` است: `usercontactsupdated.Handler` envelope را decode و validate می‌کند و `contact.SyncFanOut.FanOut(env.Data)` را با کل `UserContactsUpdatedData` (`userId`، `deviceId`، `newContacts`، `removeContacts`، `changeType`) صدا می‌زند. persist داخل خود `usersynccontacts` است (پکیج persist جدا ندارد) و ack سوکتی وجود ندارد:

```text
GetOtherUserDeviceIDs → فیلتر خالی/تکراری → یک AppendBatch → اگر موفق بود: EmitAssigned با seq برگشتی از store
```

- **یک اسم:** `event_type` در store (`deviceevent.EventTypeUserSyncContacts`) و `event` روی wire هر دو `user:sync:contacts` هستند.
- لیست دستگاه‌ها از `GetOtherUserDeviceIDs(data.UserID, data.DeviceID)` می‌آید؛ دستگاه originating (`env.Data.DeviceID`) همان‌جا حذف می‌شود. deviceId خالی رد می‌شود و تکرار ⇒ فقط اولی.
- **یک payload برای همه:** ciphertext per-device ندارد. payload ذخیره‌شده JSON همان `UserSyncContactsPayload` (`{contacts: [...], removeContacts: [...], changeType}`) است، یک بار marshal و برای همه‌ی ردیف‌ها کپی می‌شود. `contacts` از `newContacts` کافکا ساخته می‌شود؛ `removeContacts` و `changeType` بدون تغییر عبور می‌کنند. wire: `{deviceEventSeq, contacts, removeContacts, changeType}`؛ اگر هر لیست nil باشد `[]` می‌رود (در realtime و replay یکسان). ردیف‌های قدیمی که این دو فیلد را ندارند در replay با `removeContacts: []` و `changeType: ""` می‌روند.
- `user_id` همان `data.UserID` است. **بدون idempotency key**؛ پیام تکراری کافکا ردیف تازه با seq تازه می‌سازد. نه Redis INCR، نه Kafka.
- اگر مقصدی نماند، RPC زده نمی‌شود و `nil` برمی‌گردد.
- خطای lookup دستگاه ⇒ بدون persist و emit، خطا برمی‌گردد. خطای `AppendBatch` یا پاسخ ناجور (طول یا device_id ایندکس‌به‌ایندکس) ⇒ بدون emit، خطا برمی‌گردد (قبلاً خطای `DispatchToDevices` بلعیده می‌شد).
- **⚠️ retry کافکا هنوز وجود ندارد:** commit policy فعلی runner (`internal/infrastructure/messaging/kafka/runner.go`) offset را **همیشه** mark می‌کند، پس خطای برگشتی فقط لاگ می‌شود و پیام skip می‌شود. تا وقتی آن policy retry/DLQ نگیرد، شکست store یعنی از دست رفتن این event.
- emit با `UniformDeviceUserIDs(..., userID)` و best-effort است؛ ردیف‌ها durable هستند و شکست emit با replay جبران می‌شود.

### ۶.۱۳ `SESSION_LOGOUT` (فاز ۱۰)

این event هم از سوکت نمی‌آید. trigger آن topic کافکای `user.sessions.logout_requested` است: `usersessionslogoutrequested.Handler` envelope را decode و validate می‌کند (userId خالی، devices خالی و item خالی رد می‌شوند؛ بدون تغییر) و `session.LogoutFanOut.FanOut(userID, devices)` را صدا می‌زند. persist داخل خود `sessionlogout` است و ack سوکتی وجود ندارد:

```text
فیلتر devices → یک AppendBatch → اگر موفق بود: EmitAssigned با seq برگشتی از store → DevicesChangedFanOut (user:update:devices)
```

- **یک اسم:** `event_type` در store (`deviceevent.EventTypeSessionLogout`) و `event` روی wire هر دو `SESSION_LOGOUT` هستند.
- لیست دستگاه‌ها **از payload کافکا** است، نه از query. originating حذف نمی‌شود؛ همان deviceهایی که باید logout شوند. deviceId خالی (بعد از TrimSpace) رد می‌شود و تکرار ⇒ فقط اولی.
- payload ذخیره‌شده JSON همان `SessionLogoutPayload{}` یعنی `{}` است، یک بار marshal و برای همه کپی می‌شود. wire بدون تغییر: `{deviceEventSeq}` (در realtime و replay یکسان).
- `user_id` همان `userID` آرگومان `FanOut` است. **بدون idempotency key**؛ پیام تکراری کافکا ردیف تازه با seq تازه می‌سازد. نه Redis INCR، نه Kafka.
- **`user:update:devices` substrate نیست** (بدون seq، بدون persist، بدون replay). فقط ترتیبش عوض شد: بعد از persist و emit موفق زده می‌شود، یا وقتی بعد از فیلتر هیچ مقصدی نمانده (در این حالت RPC زده نمی‌شود).
- **امضای `FanOut` حالا `error` برمی‌گرداند.** خطای `AppendBatch` یا پاسخ ناجور ⇒ بدون emit، **بدون** `user:update:devices`، و خطا تا هندلر کافکا بالا می‌رود (هندلر wrap می‌کند). قبلاً خطای `DispatchToDevices` بلعیده می‌شد و هندلر بعد از validate همیشه `nil` برمی‌گرداند.
- **⚠️ همان محدودیت contacts:** runner کافکا offset را همیشه mark می‌کند، پس خطای برگشتی فعلاً فقط لاگ می‌شود و retry واقعی (که persist و nudge را با هم تکرار کند) تا تغییر آن policy اتفاق نمی‌افتد.
- emit با `UniformDeviceUserIDs(..., userID)` و best-effort است.

---

## ۷. Notification (`directmessagenotification`)

- فقط در حالت non-blocked و **بعد از persist موفق** صدا زده می‌شود.
- روی `AsyncRunner` اجرا می‌شود و هیچ هزینه‌ای روی hot path ندارد.
- شرط ارسال: دستگاه **اصلی (موبایل)** گیرنده آفلاین باشد (`admin:online-device:{userID}` وجود نداشته باشد).
- اگر lookup حضور خطا بدهد ← fail-as-online، یعنی push فرستاده نمی‌شود.
- **هیچ ارتباطی با seq ندارد.**

---

## ۸. ⭐ سیستم `seq`

### ۸.۱ مفهوم seq

- **`seq` برای هر دستگاه است**: نه برای هر چت، نه برای هر کاربر، نه برای هر پیام.
- **یک پیام روی دستگاه‌های مختلف seq متفاوت دارد**. مثلاً روی B1 مقدار ۴۲ و روی B2 مقدار ۱۷.
- seq فقط برای این است که هر دستگاه بداند «تا کجای log خودم را دیده‌ام». ترتیب سراسری یا ترتیب پیام‌های یک چت را نشان **نمی‌دهد**.
- در wire با نام `deviceEventSeq`، در envelope داخلی با نام `DeviceSeq` و در store با نام `device_seq` می‌آید.

### ۸.۲ دو منبع seq در فاز ۱

| مسیر | منبع seq | persist | emit |
|---|---|---|---|
| `DIRECT_MESSAGE_SEND` (DELIVERED / SYNC) | **store** (`AppendBatch`) | همان RPC، **قبل از** ack | `EmitAssigned` بعد از ack |
| `EDIT_DIRECT_MESSAGE` (EDITED / EDIT_SYNC) | **store** (`AppendBatch`، بدون کلید) | همان RPC، **قبل از** ack | `EmitAssigned` بعد از ack |
| `DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC` (DELETED_FOR_EVERYONE) | **store** (`AppendBatch`، بدون کلید) | همان RPC، **قبل از** ack | `EmitAssigned` بعد از ack |
| `DIRECT_MESSAGE_DELETE_FOR_ME_SYNC` (DELETED_FOR_ME) | **store** (`AppendBatch`، بدون کلید) | همان RPC، **قبل از** ack | `EmitAssigned` بعد از ack |
| `DIRECT_MESSAGE_DELETE_CHAT_SYNC` (CHAT_DELETED) | **store** (`AppendBatch`، بدون کلید) | همان RPC، **قبل از** ack | `EmitAssigned` بعد از ack |
| `DIRECT_MESSAGE_CLEAR_SYNC` (store: CLEARED) | **store** (`AppendBatch`، بدون کلید) | همان RPC، **قبل از** ack | `EmitAssigned` بعد از ack |
| `PIN_CHAT_SYNC` | **store** (`AppendBatch`، بدون کلید) | همان RPC، **قبل از** ack | `EmitAssigned` بعد از ack |
| `ARCHIVE_CHAT_SYNC` | **store** (`AppendBatch`، بدون کلید) | همان RPC، **قبل از** ack | `EmitAssigned` بعد از ack |
| `user:sync:contacts` (از کافکا) | **store** (`AppendBatch`، بدون کلید) | همان RPC، **قبل از** emit (ack ندارد) | `EmitAssigned` بعد از persist |
| `SESSION_LOGOUT` (از کافکا) | **store** (`AppendBatch`، بدون کلید) | همان RPC، **قبل از** emit (ack ندارد) | `EmitAssigned` بعد از persist، سپس `user:update:devices` |
### ۸.۳ seq در مسیر send (store)

- seq را **store** هنگام `AppendBatch` تخصیص می‌دهد. گیت‌وی هیچ شمارنده‌ای برای این مسیر ندارد.
- persist **قبل از** ack و emit است. پس هر `deviceEventSeq` که کلاینت می‌بیند، در store وجود دارد.
- شکست RPC ← هیچ emit‌ای انجام نمی‌شود. از دید گیت‌وی gap ایجاد نمی‌شود. اینکه store در صورت شکست seq مصرف می‌کند یا نه، به پیاده‌سازی store بستگی دارد.

### ۸.۴ شمارنده‌ی قدیمی Redis — حذف شد

- **فاز ۱۱:** مسیر نوشتن حذف شد: `DispatchToDevices`، `devicesequence.GetNextSeqBatch` (pipeline از `INCR`)، Kafka publish به topic `device-event-store` (`publishToStore`، پکیج `deviceeventstorepublisher`، `messaging.TopicDeviceEventStore` و DTO `deviceeventstore.Message`). store از قبل این topic را نمی‌خواند.
- **فاز ۱۲:** checkpoint هنگام disconnect که این شمارنده را می‌خواند حذف شد (بخش ۸.۸).
- **فاز ۱۳:** IDENTIFY دیگر این شمارنده را نمی‌خواند (بخش ۸.۷). پکیج `devicesequence` و helper کلید `deviceevent.DeviceSeqKey` حذف شدند.
- کلیدهای `device_seq:{deviceID}` موجود در Redis پاک نشده‌اند، ولی هیچ کدی دیگر آن‌ها را نمی‌خواند یا نمی‌نویسد.

### ۸.۵ Delivery (Directed Routing)

- `RouteToDevice` با `(userID, deviceID)` از **Connection Registry** socketهای زنده را پیدا می‌کند و روی inbox نودِ صاحب socket publish می‌کند.
- اگر دستگاه **آفلاین** باشد: یک `slog.Warn` ثبت می‌شود، `MissReporter` گزارش می‌دهد و خطا برنمی‌گردد. بازیابی **فقط** با replay در اتصال بعدی است.

### ۸.۶ مثال عددی (مسیر send)

- کاربر A دستگاه A1 (فرستنده) و A2 را دارد. کاربر B دستگاه B1 و B2 را دارد.
- A1 پیامی با `clientMessageId = c-1` و envelopeهای `{B1, B2, A2(companion), A1(companion)}` می‌فرستد.

| قدم | خروجی |
|---|---|
| `AppendBatch` | entries به ترتیب: `B1/DELIVERED (c-1:B1:DIRECT_MESSAGE_DELIVERED)`، `B2/DELIVERED`، `A2/SYNC (c-1:A2:DIRECT_MESSAGE_SYNC)`. A1 حذف شده است. |
| پاسخ store | `[{B1,42},{B2,17},{A2,100}]` |
| ack به A1 | `DIRECT_MESSAGE_SEND_RESPONSE` (بدون seq) |
| emit موازی | B1: `DELIVERED{deviceEventSeq:42}`، B2: `DELIVERED{deviceEventSeq:17}`، A2: `SYNC{deviceEventSeq:100, canSeen:true}` |

اگر RPC شکست بخورد: A1 خطای `INTERNAL_SERVER_ERROR` می‌گیرد، B1، B2 و A2 چیزی نمی‌گیرند و A1 با همان `c-1` دوباره می‌فرستد.

### ۸.۷ Replay (بازیابی آفلاین)

```mermaid
sequenceDiagram
    participant C as دستگاه
    participant I as IDENTIFY handler
    participant DS as devicesync
    participant DR as devicereplay
    participant ST as device-event-store (gRPC)

    C->>I: IDENTIFY {lastDeviceEventSeq, appState}
    I->>C: IDENTIFY_ACK
    I->>DS: OnIdentify(deviceId, last)
    DS->>DR: LoadBatch(deviceId, last)
    DR->>ST: LoadBatch(deviceId, deviceEventSeq=last)
    ST-->>DR: rows + nextSeq + hasMore
    DR->>DR: برای هر row: registry.Get(eventType) → DecodePayload → Transformer
    alt صفحه خالی
        DS-->>I: replay لازم نیست (هیچ emit‌ای نیست)
    else صفحه ردیف دارد
        DS->>C: DEVICE_EVENT_BATCH {events, nextSeq, hasMore}
        loop تا وقتی hasMore=true
            C->>DS: DEVICE_SYNC_NEXT {lastDeviceEventSeq: nextSeq}
            DS->>DR: LoadBatch(...)
            DS->>C: DEVICE_EVENT_BATCH
        end
    end
```

- ردیف‌های send با همان decoder و transformer realtime بازسازی می‌شوند، پس شکل replay با realtime یکی است. این round-trip در تست `directmessagesendpersist` چک می‌شود.
- **سرور cursor را نگه نمی‌دارد (stateless).** اندازه‌ی صفحه و `hasMore` را store تعیین می‌کند.
- اگر **event_type در رجیستری نباشد** ← کل batch خطا می‌دهد (fail-fast).
- **در طول replay، رویدادهای realtime بافر نمی‌شوند.** کلاینت باید با `deviceEventSeq` dedupe و مرتب کند.
- **تصمیم replay فقط از store است (فاز ۱۳).** `OnIdentify` یک‌بار `LoadBatch(deviceId, lastDeviceEventSeq)` صدا می‌زند. دستگاه وقتی عقب است که store بعد از `lastDeviceEventSeq` ردیف داشته باشد. صفحه‌ی خالی یعنی no-op: به دستگاه به‌روز هیچ `DEVICE_EVENT_BATCH` خالی‌ای فرستاده نمی‌شود. خطای store ← `INTERNAL_SERVER_ERROR` به همان سوکت.
- **`DEVICE_SYNC_NEXT` تغییری نکرده است:** `EmitNextBatch` همیشه جواب می‌دهد، حتی با صفحه‌ی خالی.

### ۸.۸ Checkpoint هنگام disconnect — حذف شد (فاز ۱۲)

قبلاً `devicecheckpoint.Checkpoint` هنگام disconnect مقدار `GET device_seq:{deviceId}` (Redis) را روی topic `device-check-point` publish می‌کرد. این مسیر کامل حذف شد، چون:

- از فاز ۱۱ کسی آن کلید Redis را جلو نمی‌برد، پس checkpoint تقریباً همیشه `0` بود و seqهای store را نمی‌دید.
- `device-event-store` جدول و consumer چک‌پوینت را حذف کرده است، پس این publish به جایی نمی‌رسید.

پکیج‌های `devicecheckpoint` (application و domain)، `devicecheckpointpublisher` و ثابت `messaging.TopicDeviceCheckPoint` حذف شدند. disconnect حالا فقط admin Untrack، deregister در directed routing و NATS device-offline را انجام می‌دهد و دیگر از `AsyncRunner` استفاده نمی‌کند. replay همچنان client-driven است (`lastDeviceEventSeq` + `LoadBatch`).

---

## ۹. تضمین‌ها برای مسیر send

**تضمین می‌شود:**

- ack موفق ⇒ همه‌ی ردیف‌های گیرنده و companion در store persist شده‌اند.
- هر `deviceEventSeq` که روی `DIRECT_MESSAGE_DELIVERED` / `DIRECT_MESSAGE_SYNC` emit می‌شود، همان seq ذخیره‌شده در store است.
- شکست store ⇒ نه ack موفق، نه emit، نه notification.
- receiver و sender-sync با هم در یک RPC persist می‌شوند. اینکه یک RPC در store اتمیک است یا نه، به پیاده‌سازی store بستگی دارد.
- resend کلاینت با همان `messageId` ردیف تکراری نمی‌سازد (کلید idempotency).
- resend در بازه‌ی TTL همان `messageId` ِ سرور را در ack، emit و replay دارد.
- شکل رویداد replayشده با شکل realtime یکسان است.

**تضمین نمی‌شود:**

| موضوع | علت |
|---|---|
| رسیدن realtime | emit بعد از persist، best-effort است. دستگاه آفلاین یا routing ناموفق با replay جبران می‌شود. |
| ترتیب رسیدن realtime بین دو پیام پشت‌سرهم به یک دستگاه | emitها per-device goroutine هستند. کلاینت باید با `deviceEventSeq` مرتب کند. |
| یکتایی seq بین send و eventهای دیگر | دو شمارنده‌ی مستقل (بخش ۱۰). |
| شمارش unread | `chat-message-new` best-effort است (`chat-state-integration.md` بخش ۹). |

---

## ۱۰. ⚠️ مشکلات شناخته‌شده‌ی فاز ۱ (عمداً به فاز بعد موکول شده)

1. **دو شمارنده برای یک دستگاه (میراث).** از فاز ۱۰ همه‌ی eventها از شمارنده‌ی store استفاده می‌کنند و از فاز ۱۱ مسیر نوشتن شمارنده‌ی Redis کلاً حذف شده است. ولی seqهایی که قبلاً از Redis صادر شده‌اند با seqهای store هماهنگ نیستند:
   - ممکن است یک دستگاه از هر دو منبع یک عدد یکسان گرفته باشد. کلاینتی که با `deviceEventSeq` dedupe می‌کند، یکی را دور می‌ریزد.
   - ترتیب seqها بین دو منبع معنایی ندارد.
2. **(حل شد در فاز ۱۳) تصمیم replay در IDENTIFY.** تصمیم حالا با `LoadBatch` بعد از `lastDeviceEventSeq` گرفته می‌شود و Redis خوانده نمی‌شود (بخش ۸.۷). `GetHead` ساخته نشد؛ همان صفحه‌ی اول هم تصمیم است هم batch اول.
3. **کلیدهای `device_seq:*` در Redis باقی‌اند.** کد دیگر آن‌ها را نه می‌نویسد نه می‌خواند و برای IDENTIFY هم لازم نیستند. پاک‌سازی‌شان در محیط واقعی یک کار ops جداست.
4. **(حل شد در فاز ۴ ِ chat-state) `messageId` سرور در هر resend از نو ساخته می‌شود.** اگر RPC اول در store ثبت شده باشد ولی پاسخش نرسیده باشد (مثلاً timeout):
   - resend یک `messageId` سرور جدید می‌سازد.
   - store با همان کلید ردیف تکراری نمی‌سازد، پس ردیف ذخیره‌شده `messageId` درخواست **اول** را دارد.
   - ولی ack و emit این بار `messageId` جدید را دارند، و replay بعدی `messageId` اول را تحویل می‌دهد.
   - راه‌حل: `directmessageid` اولین `messageId` و `timestamp` را با `SETNX` روی کلید `dm:msgid:{senderUserId}:{clientMessageId}` نگه می‌دارد و resend همان‌ها را می‌گیرد. محدودیت باقی‌مانده: روی خطای Redis fail-open است، و resend ِ دیرتر از TTL (`redis.ttl.direct_message_id`) هم `messageId` تازه می‌گیرد.
5. **دستگاه فرستنده (originating) ردیف seqدار نمی‌گیرد.** مثل قبل، فقط ack می‌گیرد.
6. **لیست دستگاه‌ها سمت کلاینت تعیین می‌شود.** سرور envelopeها را با لیست واقعی دستگاه‌ها تطبیق نمی‌دهد.
7. **fail-open در block check** ← در صورت خطای سرویس block، پیام به گیرنده می‌رسد.

---

## ۱۱. ناسازگاری بین کد و کامنت‌ها (خارج از این فاز)

| محل | کامنت می‌گوید | رفتار واقعی |
|---|---|---|
| `domain/event/events.go` (بلوک DeviceSync) | dispatcher رویدادهای realtime را در پنجره‌ی SYNCING بافر می‌کند. | بافری وجود ندارد. |
کامنت‌های گمراه‌کننده‌ی handler در این فاز اصلاح شده‌اند: «sender-sync placeholder است»، «persist وجود ندارد» و «ack قبل از fan-out».

---

## ۱۲. سؤال‌هایی که فاز بعد باید جواب بدهد

- **gap:** آیا کلاینت باید gap را تشخیص دهد و درخواست fill بدهد؟
- **دستگاه فرستنده:** آیا A1 هم باید رویداد seqدار (یا seq داخل ack) بگیرد؟
- **لیست دستگاه‌ها:** آیا سرور باید envelopeها را با لیست واقعی دستگاه‌ها تطبیق دهد؟
- **سازگاری با اپ‌ها:** فیلدهای `deviceEventSeq`، `DEVICE_EVENT_BATCH`، `DEVICE_SYNC_NEXT` و `lastDeviceEventSeq` قرارداد فعلی کلاینت‌ها هستند. هر تغییری باید additive باشد یا نسخه‌بندی شود.
