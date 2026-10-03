# معماری فعلی `DIRECT_MESSAGE_SEND` و سیستم `seq` در dispatcher

> هدف این سند: توضیح **دقیق پیاده‌سازی فعلی** (نه طراحی ایده‌آل) تا مبنای بازطراحی معماری باشد.
> هر جا رفتار کد با کامنت‌های داخل کد فرق دارد، در بخش «ناسازگاری‌ها» آمده است.

---

## ۱. خلاصه در چند خط

- کلاینت `DIRECT_MESSAGE_SEND` را با **یک ciphertext برای هر دستگاه** (حداکثر ۵ envelope) می‌فرستد.
- گیت‌وی پیام را **هیچ‌جا به‌عنوان «پیام» ذخیره نمی‌کند**. تنها ذخیره‌سازی، نسخه‌ی **per-device** آن در `device-event-store` (از طریق Kafka) است.
- به فرستنده بلافاصله `DIRECT_MESSAGE_SEND_RESPONSE` (ack) برمی‌گردد. این ack **seq ندارد**.
- بعد از ack دو fan-out جدا انجام می‌شود:
  1. **Receiver delivery** ← رویداد `DIRECT_MESSAGE_DELIVERED` به دستگاه‌های گیرنده.
  2. **Sender sync** ← رویداد `DIRECT_MESSAGE_SYNC` به دستگاه‌های دیگرِ خودِ فرستنده.
- هر fan-out از `eventdispatcher.DispatchToDevices` رد می‌شود. این تابع برای **هر دستگاه** یک `seq` اختصاصی از Redis می‌گیرد (`INCR device_seq:{deviceId}`). بعد رویداد را **ناهمزمان** روی Kafka می‌نویسد و **همزمان** به‌صورت realtime به دستگاه route می‌کند.
- دستگاهی که آفلاین بوده، در `IDENTIFY` مقدار `lastDeviceEventSeq` خودش را می‌فرستد. اگر از seq فعلی Redis عقب‌تر باشد، رویدادهای جاافتاده با `DEVICE_EVENT_BATCH` / `DEVICE_SYNC_NEXT` از `device-event-store` (gRPC `LoadBatch`) replay می‌شوند.

---

## ۲. نقشه‌ی فایل‌ها

| نقش | فایل |
|---|---|
| Handler ورودی | `internal/interfaces/socketio/handler/directchat/directmessagesend/handler.go` |
| Validator | `internal/application/service/directmessagevalidator/validator.go` |
| DTO ورودی | `internal/domain/chat/directmessage/` (`DirectChatMessagePayload`) |
| سازنده‌ی ack | `internal/application/service/directmessageresponse/builder.go` |
| Receiver fan-out | `internal/application/service/directmessagedelivery/{dispatcher.go,wire.go}` |
| Sender-sync fan-out | `internal/application/service/directmessagesendersync/{dispatcher.go,wire.go}` |
| Push notification | `internal/application/service/directmessagenotification/` |
| **Substrate / seq** | `internal/application/service/eventdispatcher/dispatcher.go` |
| تخصیص seq | `internal/application/service/devicesequence/service.go` |
| Redis INCR pipeline | `internal/infrastructure/cache/redis/client.go` (`IncrBatchValues`) |
| Kafka persist | `internal/application/service/deviceeventstorepublisher/publisher.go` |
| Envelope / payloadها / کلید Redis | `internal/domain/deviceevent/types.go` |
| Replay | `internal/application/service/devicereplay/service.go` |
| Sync orchestration | `internal/application/service/devicesync/service.go` |
| رجیستری transformer برای replay | `cmd/gateway/providers.go` (`provideWireTransformerRegistry`) |
| `DEVICE_SYNC_NEXT` | `internal/interfaces/socketio/handler/syncdevice/devicesyncnext/handler.go` |
| hook در IDENTIFY | `internal/interfaces/socketio/identify/identify.go` |
| Checkpoint هنگام disconnect | `internal/application/service/devicecheckpoint/service.go` |
| Routing | `internal/application/routing/dispatcher/dispatcher.go` (`RouteToDevice`) |

---

## ۳. قرارداد Wire

### ۳.۱ ورودی: `DIRECT_MESSAGE_SEND` (کلاینت ← سرور)

```json
{
  "messageId": "<uuidv7 کلاینت>",
  "messageType": "TEXT | ...",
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

### ۳.۲ Ack: `DIRECT_MESSAGE_SEND_RESPONSE` (فقط به همان socket فرستنده)

```json
{ "event": "DIRECT_MESSAGE_SEND_RESPONSE", "status": "...",
  "data": { "chatId": "...", "messageId": "<UUIDv7 سرور>", "clientMessageId": "<messageId کلاینت>", "canSeen": true } }
```

- `messageId` را **سرور** می‌سازد (`ids.NewMessageID()`). `clientMessageId` همان id کلاینت است.
- این ack از مسیر `EmitLocal` می‌رود، **نه** از substrate. پس `deviceEventSeq` ندارد، persist نمی‌شود و replay هم نمی‌شود.

### ۳.۳ گیرنده: `DIRECT_MESSAGE_DELIVERED`

```json
{ "event": "DIRECT_MESSAGE_DELIVERED", "status": "...",
  "data": { "deviceEventSeq": 42, "messageId": "...", "messageType": "...", "replyToMessageId": "...?",
            "isForward": false, "chatId": "...", "timestamp": <serverTimestamp>, "receiverUserId": "...",
            "senderUserId": "...", "senderDeviceId": "...", "displayName": "...?", "ciphertext": "..." } }
```

### ۳.۴ دستگاه‌های دیگر فرستنده: `DIRECT_MESSAGE_SYNC`

همان فیلدهای بالا، **بدون** `displayName` و **به‌علاوه‌ی** `canSeen`.

> `timestamp` خروجی همیشه **زمان سرور** است (`time.Now().UnixMilli()` در handler). `timestamp` کلاینت فقط در validation چک می‌شود (≠ 0) و بعد دور ریخته می‌شود.

---

## ۴. جریان کامل (sequence diagram)

```mermaid
sequenceDiagram
    autonumber
    participant S as دستگاه فرستنده (A1)
    participant H as Handler (directmessagesend)
    participant B as UserBlockService
    participant D as Receiver Dispatcher
    participant N as Notification Processor
    participant SS as SenderSync Dispatcher
    participant ED as eventdispatcher.DispatchToDevices
    participant R as Redis (device_seq:*)
    participant K as Kafka (device-event-store)
    participant RT as Directed Routing
    participant RX as دستگاه‌های گیرنده (B1,B2)
    participant A2 as دستگاه دیگر فرستنده (A2)

    S->>H: DIRECT_MESSAGE_SEND
    H->>H: decode + validate (3 لایه)
    H->>H: session(socketID) → userId, deviceId, displayName
    H->>H: Build ack (messageId=UUIDv7 سرور, canSeen=true)
    H->>B: IsBlocked(receiver, sender)  [fail-open]

    alt گیرنده فرستنده را block کرده
        H->>SS: Dispatch(canSeen=false)
        SS->>ED: DispatchToDevices([A2], DIRECT_MESSAGE_SYNC)
        ED->>R: INCR pipeline
        ED-->>K: publish (async)
        ED->>RT: RouteToDevice(A2)
        H->>S: ack (canSeen=false)
    else حالت عادی
        H->>S: ack (canSeen=true)
        H->>D: Dispatch
        D->>ED: DispatchToDevices([B1,B2], DIRECT_MESSAGE_DELIVERED)
        ED->>R: INCR device_seq:B1, device_seq:B2 (یک round-trip)
        par به ازای هر دستگاه (goroutine)
            ED-->>K: publish(B1, seq) (async, detached)
            ED->>RT: RouteToDevice(B1)
            RT->>RX: DIRECT_MESSAGE_DELIVERED{deviceEventSeq}
        and
            ED-->>K: publish(B2, seq) (async)
            ED->>RT: RouteToDevice(B2)
        end
        ED-->>D: wg.Wait() (فقط emitها، نه persistها)
        H->>N: Process (async روی AsyncRunner)
        H->>SS: Dispatch(canSeen=true)
        SS->>ED: DispatchToDevices([A2], DIRECT_MESSAGE_SYNC)
        ED->>R: INCR device_seq:A2
        ED-->>K: publish (async)
        ED->>RT: RouteToDevice(A2)
        RT->>A2: DIRECT_MESSAGE_SYNC{deviceEventSeq, canSeen}
    end
```

---

## ۵. Handler گام‌به‌گام

```164:285:internal/interfaces/socketio/handler/directchat/directmessagesend/handler.go
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	// ... decode → validate → session → Build → IsBlocked → branch ...
}
```

1. **Decode**: آرگومان اول می‌تواند string، `[]byte` یا object باشد. اگر decode شکست بخورد ← `BAD_REQUEST`.
2. **Validate** (سه لایه، در `directmessagevalidator`):
   - **لایه‌ی ۱ (فیلدهای مشترک):**
     - `messageId`، `receiverUserId` و (اگر باشد) `replyToMessageId` باید uuidv7 باشند.
     - `messageType` باید جزو enum باشد.
     - `chatid.Validate`.
     - `timestamp != 0`.
   - **لایه‌ی ۲ (envelopeها):**
     - تعداد بین ۱ و ۵ (`MinEnvelopesPerMessage` / `MaxEnvelopesPerMessage`).
     - `deviceId` هر envelope uuidv7 باشد.
     - `ciphertext` غیرخالی، حداکثر 65536 و base64 باشد.
   - **لایه‌ی ۳:** strategyهای per-type. هر ۹ مورد فعلاً stub هستند و `nil` برمی‌گردانند.
   - هر خطا ← `BAD_REQUEST`.
3. **Session**: `UserID`، `DeviceID` و `DisplayName` از session ذخیره‌شده‌ی socket خوانده می‌شوند. این مقادیر هرگز از payload نمی‌آیند.
4. **ساخت ack**: `messageId` سرور (UUIDv7)، `clientMessageId` و `canSeen=true`.
5. **`serverTimestamp`** = `time.Now().UnixMilli()`.
6. **Block check**: `IsBlocked(receiverUserId, senderUserId)` یعنی «آیا گیرنده فرستنده را block کرده؟». این چک **fail-open** است: اگر سرویس block خطا بدهد، پیام فرستاده می‌شود.
7. **شاخه‌ی Block** (خط‌های ۲۶۳ تا ۲۶۵):
   - `envelope.Data.CanSeen = false`.
   - `senderSync.Dispatch(...)` اجرا می‌شود، پس دستگاه‌های دیگر فرستنده پیام را با `canSeen=false` می‌گیرند.
   - ack با `canSeen=false` به فرستنده می‌رود.
   - **هیچ چیزی به گیرنده نمی‌رسد** و notification هم نیست.
   - فرستنده نمی‌فهمد block شده؛ فقط فلگ `canSeen` را می‌بیند.
8. **شاخه‌ی عادی**:
   - `EmitLocal(ack)`. این تنها جایی است که خطا به caller برمی‌گردد.
   - بعد `dispatchAsyncFanout` اجرا می‌شود. با وجود اسمش، **ترتیبی و روی همان goroutine handler** اجرا می‌شود:
     1. `dispatcher.Dispatch` (receiver delivery). همزمان است و منتظر `wg.Wait()` همه‌ی emitهای گیرنده می‌ماند.
     2. `notification.Process`. داخل خودش async است.
     3. `senderSync.Dispatch`.
   - در آخر `metrickit.MessageSent`.

> نکته: چون sender-sync **بعد از** `wg.Wait()` گیرنده اجرا می‌شود، تأخیر رسیدن `DIRECT_MESSAGE_SYNC` به دستگاه‌های دیگر فرستنده به سرعت routing دستگاه‌های گیرنده وابسته است.

---

## ۶. Receiver Delivery (`directmessagedelivery`)

- روی `envelopes` حلقه می‌زند و `IsSenderCompanion=true` و envelopeهای خالی را **رد می‌کند**.
- برای هر دستگاه گیرنده یک `PayloadBuilder` (closure) می‌سازد که `DirectMessageDeliveredPayload` برمی‌گرداند. بین دستگاه‌ها **فقط `Ciphertext` فرق دارد**.
- این را صدا می‌زند:

```go
DispatchToDevices(ctx, deviceIDs, deviceevent.EventTypeDirectMessageDelivered, builders, &DispatchOptions{
    Transformer:   toDirectMessageDeliveredWirePayload,
    DeviceUserIDs: UniformDeviceUserIDs(deviceIDs, in.ReceiverUserID),
})
```

- `DeviceUserIDs` الزامی است. بدون آن، persist **skip** می‌شود (بخش ۹.۵).

## ۷. Sender Sync (`directmessagesendersync`)

- فقط envelopeهایی را می‌گیرد که `IsSenderCompanion=true` دارند. `OriginatingDeviceID` (همان دستگاهی که پیام را فرستاده) **حذف** می‌شود، چون آن دستگاه ack گرفته است.
- payload آن `DirectMessageSyncPayload{DirectMessageDeliveredPayload, CanSeen}` است، با `SenderDeviceID = OriginatingDeviceID` و **بدون** `DisplayName`.
- event type آن `EventTypeDirectMessageSync` و `DeviceUserIDs = SenderUserID` است.
- decoder این نوع در replay، `CanSeen` را **از قبل `true`** می‌گذارد، تا رویدادهایی که قبل از اضافه شدن این فیلد persist شده‌اند `canSeen=true` replay شوند.

## ۸. Notification (`directmessagenotification`)

- روی `AsyncRunner` (worker pool مشترک) اجرا می‌شود و هیچ هزینه‌ای روی hot path ندارد.
- شرط ارسال: دستگاه **اصلی (موبایل)** گیرنده آفلاین باشد، یعنی کلید `admin:online-device:{userID}` وجود نداشته باشد.
- اگر lookup حضور خطا بدهد ← **fail-as-online**، یعنی push فرستاده نمی‌شود.
- خروجی آن یک push `chat:direct:new` از طریق Kafka است.
- **هیچ ارتباطی با seq ندارد.**

---

## ۹. ⭐ سیستم `seq` در dispatcher (بخش اصلی)

### ۹.۱ مفهوم seq

- **`seq` برای هر دستگاه است**: نه برای هر چت، نه برای هر کاربر، نه برای هر پیام.
- هر دستگاه یک شمارنده‌ی یکنوا (monotonic) دارد که **همه‌ی نوع رویدادها** (`DIRECT_MESSAGE_DELIVERED`، `DIRECT_MESSAGE_SYNC`، edit، delete، clear، `usercontactsupdated`، logout و ...) در آن مشترک‌اند.
- پس **یک پیام روی دستگاه‌های مختلف seq متفاوت دارد**. مثلاً روی B1 مقدار ۴۲ و روی B2 مقدار ۱۷.
- seq فقط برای این است که هر دستگاه بداند «تا کجای log خودم را دیده‌ام». ترتیب سراسری یا ترتیب پیام‌های یک چت را نشان **نمی‌دهد**.
- در wire با نام `deviceEventSeq`، در envelope داخلی با نام `DeviceSeq` و در store با نام `device_seq` می‌آید.

### ۹.۲ تخصیص seq در Redis

- **کلید:** `deviceevent.DeviceSeqKey(id)` ← `"device_seq:{deviceID}"`.

```412:414:internal/domain/deviceevent/types.go
func DeviceSeqKey(deviceID string) string {
	return fmt.Sprintf("device_seq:%s", deviceID)
}
```

- `devicesequence.GetNextSeqBatch(ctx, deviceIDs)`:
  - برای هر دستگاه یک کلید می‌سازد. `deviceID` خالی ← خطا.
  - `cache.IncrBatchValues(keys)` را صدا می‌زند: یک **Redis pipeline** شامل یک `INCR` برای هر کلید، در **یک round-trip**.
  - طول نتیجه را چک می‌کند و `map[deviceID]seq` برمی‌گرداند.
- **ویژگی‌های مهم:**
  - **pipeline است، نه `MULTI/EXEC`.** هر `INCR` به‌تنهایی atomic است، ولی کل batch تراکنش نیست. این مشکلی ایجاد نمی‌کند، چون هر کلید مستقل است.
  - **اولین `INCR` مقدار ۱ برمی‌گرداند.** seq از ۱ شروع می‌شود و ۰ یعنی «هیچ رویدادی نبوده».
  - **TTL ندارد.** برای هر دستگاهی که تا حالا وجود داشته، یک کلید برای همیشه می‌ماند.
  - **منبع حقیقت شمارنده فقط Redis است.** اگر Redis داده‌اش را از دست بدهد (flush یا failover بدون persistence)، شمارنده دوباره از ۱ شروع می‌شود (بخش ۱۱).
- `GetCurrentSeq(deviceID)` یک `GET` ساده است و اگر کلید نباشد ۰ برمی‌گرداند. فقط در IDENTIFY (تشخیص نیاز به replay) و checkpoint استفاده می‌شود.

### ۹.۳ `DispatchToDevices` قدم‌به‌قدم

```211:309:internal/application/service/eventdispatcher/dispatcher.go
func (s *Service) DispatchToDevices(
	ctx context.Context,
	deviceIDs []string,
	eventType deviceevent.EventType,
	payloadBuilders map[string]PayloadBuilder,
	options *DispatchOptions,
) error {
	if len(deviceIDs) == 0 {
		return nil
	}

	seqMap, err := s.seq.GetNextSeqBatch(ctx, deviceIDs)
	if err != nil {
		// ... log ...
		return nil
	}
	// ... now / createdAtMs / metadata ...
	var wg stdsync.WaitGroup
	for _, deviceID := range deviceIDs {
		// ... missing seq / missing builder → warn + continue ...
		userID := userIDFor(options, deviceID)
		wg.Add(1)
		go func(deviceID, userID string, seq int64, builder PayloadBuilder) {
			// ... recover ...
			envelope := deviceevent.DeviceEvent{ DeviceSeq: seq, EventType: eventType, Payload: builder(), Metadata: metadata, CreatedAt: createdAtMs }
			s.publishToStoreAsync(ctx, deviceID, userID, envelope, now)
			wire, ok := buildWirePayload(envelope, options)
			if !ok { return }
			s.deliver(ctx, userID, deviceID, envelope, wire)
		}(deviceID, userID, seq, builder)
	}
	wg.Wait()
	return nil
}
```

ترتیب دقیق:

1. **لیست خالی** ← `return nil`.
2. **تخصیص seq دسته‌ای**: `GetNextSeqBatch`. اگر خطا بدهد ← فقط log و `return nil`. **کل رویداد برای همه‌ی دستگاه‌ها دور ریخته می‌شود**: نه persist، نه emit. فرستنده قبلاً ack گرفته است.
3. `now`، `createdAtMs` و `metadata` **یک‌بار** برای کل batch ساخته می‌شوند.
4. برای هر دستگاه:
   - اگر seq یا builder نداشت ← warn و رد شدن. **seq آن دستگاه مصرف شده ولی رویدادی برایش نیست**، پس یک gap دائمی ایجاد می‌شود.
   - `userID` از `options.DeviceUserIDs[deviceID]` خوانده می‌شود.
   - یک **goroutine جدا** با `recover` اجرا می‌شود:
     1. ساخت envelope داخلی `DeviceEvent{DeviceSeq, EventType, Payload: builder(), Metadata, CreatedAt}`.
     2. **`publishToStoreAsync`**: یک goroutine **دیگر** و detached (`context.WithoutCancel`) برای Kafka.
     3. **`buildWirePayload`**: اگر `Transformer` تعریف شده باشد خروجی آن، وگرنه `response.Success(eventType, envelope)`. اگر transformer مقدار `nil` برگرداند ← emit نمی‌شود، ولی persist قبلاً spawn شده است.
     4. **`deliver`** ← `RouteToDevice(userID, deviceID, wire)`. اگر `userID` خالی باشد، route نمی‌شود.
5. **`wg.Wait()`** فقط منتظر goroutineهای emit می‌ماند. goroutineهای persist ممکن است بعد از return هنوز در حال اجرا باشند.
6. **همیشه `nil` برمی‌گرداند.** caller هیچ‌وقت از شکست خبردار نمی‌شود.

### ۹.۴ Envelope داخلی در برابر wire

| | `DeviceEvent` (داخلی) | wire (خروجی transformer) |
|---|---|---|
| seq | `DeviceSeq` | `data.deviceEventSeq` |
| payload | struct داخلی (`DirectMessageDeliveredPayload`) | `{event, status, data:{...}}` |
| persist می‌شود؟ | **فقط `Payload`** (json) به‌علاوه‌ی فیلدهای row | خیر، در replay دوباره با همان transformer ساخته می‌شود |
| `Metadata` | دارد | persist **نمی‌شود** |

### ۹.۵ Persist (Kafka ← device-event-store)

```405:462:internal/application/service/eventdispatcher/dispatcher.go
func (s *Service) publishToStore(
	ctx context.Context,
	deviceID, userID string,
	envelope deviceevent.DeviceEvent,
	now time.Time,
) bool {
	if userID == "" {
		// ... warn: skipping persistence (emit proceeds)
		return true
	}
	payloadBytes, err := json.Marshal(envelope.Payload)
	// ...
	msg := deviceeventstore.Message{
		DeviceID:  deviceID,
		UserID:    userID,
		DeviceSeq: envelope.DeviceSeq,
		EventType: string(envelope.EventType),
		Payload:   string(payloadBytes),
		CreatedAt: now.UTC().Format(time.RFC3339Nano),
	}
	if err := s.publisher.Publish(ctx, msg); err != nil {
		return false
	}
	return true
}
```

- **Topic:** `device-event-store` (`messaging.TopicDeviceEventStore`).
- **Kafka key:** `deviceID`. همه‌ی رویدادهای یک دستگاه به یک partition می‌روند.
- **Producer:** Sarama `SyncProducer` با `Idempotent=true` و `RequiredAcks=WaitForAll`. هر publish یک goroutine را تا ack کامل broker بلاک می‌کند، و چون detached است، این زمان روی emit اثری ندارد.
- **Payload:** `json.Marshal` همان struct داخلی، به‌شکل string.
- اگر `userID` خالی باشد ← **persist نمی‌شود ولی emit انجام می‌شود** (و در نتیجه replay هم ندارد).
- مصرف‌کننده‌ی این topic سرویس جدای `device-event-store` است که row را ذخیره می‌کند. TTL آن طبق کامنت IDENTIFY یک سال است. این سرویس داخل این ریپو نیست.

### ۹.۶ Delivery (Directed Routing)

- `RouteToDevice` با `(userID, deviceID)` از **Connection Registry** socketهای زنده را پیدا می‌کند و روی inbox نودِ صاحب socket publish می‌کند. از Socket.IO room یا Redis adapter استفاده نمی‌شود.
- اگر دستگاه **آفلاین** باشد (`Targets == 0`):
  - فقط یک `slog.Warn` ثبت می‌شود.
  - `MissReporter` (Kafka یا log) مقدار `DeliveryMiss` را گزارش می‌کند.
  - **خطا برنمی‌گردد.**
  - بازیابی **فقط** با replay در اتصال بعدی است.
- اگر route خطا بدهد ← log با پیام «replay will fill gap».

### ۹.۷ مثال عددی

فرض کنید:

- کاربر A دستگاه A1 (فرستنده) و A2 را دارد. کاربر B دستگاه B1 (موبایل) و B2 (وب) را دارد.
- مقادیر فعلی Redis:
  - `device_seq:B1=41`
  - `device_seq:B2=16`
  - `device_seq:A2=99`

A1 پیامی می‌فرستد با envelopeهای `{B1, B2, A2(companion)}`:

| قدم | Redis | خروجی |
|---|---|---|
| ack به A1 | — | `DIRECT_MESSAGE_SEND_RESPONSE` (بدون seq) |
| Receiver dispatch | `INCR B1→42`، `INCR B2→17` (یک pipeline) | B1: `DELIVERED{deviceEventSeq:42}`، B2: `DELIVERED{deviceEventSeq:17}` |
| Kafka (async) | — | `{B1,42,DIRECT_MESSAGE_DELIVERED}` و `{B2,17,...}` |
| Sender sync | `INCR A2→100` (pipeline دوم) | A2: `SYNC{deviceEventSeq:100, canSeen:true}` |
| Kafka (async) | — | `{A2,100,DIRECT_MESSAGE_SYNC}` |

اگر B2 آفلاین بوده و آخرین seq که دیده ۱۵ است:

1. B2 هنگام reconnect، `IDENTIFY{lastDeviceEventSeq:15}` می‌فرستد.
2. سرور `GET device_seq:B2 = 17` را می‌خواند. چون 17 > 15، replay لازم است.
3. سرور `LoadBatch(B2, afterSeq=15)` را صدا می‌زند و store رویدادهای seq 16 و 17 را برمی‌گرداند.
4. سرور `DEVICE_EVENT_BATCH{events:[...16, ...17], nextSeq:17, hasMore:false}` را می‌فرستد.

### ۹.۸ Replay (بازیابی آفلاین)

```mermaid
sequenceDiagram
    participant C as دستگاه
    participant I as IDENTIFY handler
    participant DS as devicesync
    participant R as Redis
    participant DR as devicereplay
    participant ST as device-event-store (gRPC)

    C->>I: IDENTIFY {lastDeviceEventSeq, appState}
    I->>C: IDENTIFY_ACK
    I->>DS: OnIdentify(deviceId, last)
    DS->>R: GET device_seq:{deviceId}
    alt current ≤ last
        DS-->>I: replay لازم نیست
    else current > last
        DS->>DR: LoadBatch(deviceId, last)
        DR->>ST: LoadBatch(deviceId, deviceEventSeq=last)
        ST-->>DR: rows + nextSeq + hasMore
        DR->>DR: برای هر row: registry.Get(eventType) → DecodePayload → Transformer
        DS->>C: DEVICE_EVENT_BATCH {events, nextSeq, hasMore}
        loop تا وقتی hasMore=true
            C->>DS: DEVICE_SYNC_NEXT {lastDeviceEventSeq: nextSeq}
            DS->>DR: LoadBatch(...)
            DS->>C: DEVICE_EVENT_BATCH
        end
    end
```

- **سرور cursor را نگه نمی‌دارد (stateless).** کلاینت با `lastDeviceEventSeq` صفحه‌بندی را جلو می‌برد. اندازه‌ی صفحه و `hasMore` را سرویس store تعیین می‌کند.
- **هر عضو `events`** دقیقاً همان شکلی را دارد که realtime می‌رسید، چون همان transformer با همان envelope اجرا می‌شود. کلاینت هر دو مسیر را یکسان پردازش می‌کند.
- اگر **event_type در رجیستری نباشد** ← کل batch خطا می‌دهد (fail-fast) و `INTERNAL_SERVER_ERROR` برمی‌گردد. دستگاه تا رفع مشکل در همان نقطه گیر می‌کند.
- اگر **`GetCurrentSeq` در IDENTIFY خطا بدهد** ← fail-open، یعنی replay انجام **نمی‌شود**.
- **در طول replay، رویدادهای realtime بافر نمی‌شوند** و مستقیم و در هم‌آمیخته با batchها می‌رسند. **کلاینت باید با `deviceEventSeq` dedupe و مرتب کند.**
- کلاینت قدیمی که payload خالی بفرستد، `lastDeviceEventSeq=0` می‌گیرد و همه‌چیز را از اول replay می‌کند.

### ۹.۹ Checkpoint هنگام disconnect

`devicecheckpoint.Checkpoint`:

- مقدار `GET device_seq:{deviceId}` را می‌خواند و `{deviceId, lastDeviceSeq, checkpointedAt}` را روی topic `device-check-point` (key = deviceId) publish می‌کند.
- **این checkpoint نشان می‌دهد سرور تا کجا seq تخصیص داده است، نه اینکه کلاینت تا کجا دیده است.** منبع حقیقت replay همان `lastDeviceEventSeq` کلاینت است.
- best-effort است و روی AsyncRunner اجرا می‌شود.

---

## ۱۰. تضمین‌ها: چه چیزی تضمین می‌شود و چه چیزی نه

**تضمین می‌شود:**

- seqهای یک دستگاه **یکتا و صعودی‌اند**، به شرط سالم بودن Redis.
- رویدادها در Kafka به ترتیب رسیدن به partition ذخیره می‌شوند و key، یعنی deviceId، ثابت است.
- شکل رویداد replayشده با شکل realtime یکسان است.

**تضمین نمی‌شود:**

| موضوع | علت در کد فعلی |
|---|---|
| ترتیب رسیدن realtime به کلاینت | هر dispatch و هر دستگاه goroutine جدا دارد. دو پیام پشت‌سرهم به B1 (seq 42 و 43) ممکن است برعکس برسند. |
| ترتیب publish در Kafka برای یک دستگاه | هر persist یک goroutine detached جداست. seq 43 ممکن است زودتر از 42 به partition برسد. |
| پیوستگی seq (بدون gap) | seq **قبل از** persist و emit مصرف می‌شود. نبودِ builder، خطای marshal، خطای Kafka و `userID` خالی همگی gap می‌سازند. |
| رسیدن پیام وقتی Redis خطا می‌دهد | شکست `GetNextSeqBatch` کل رویداد را دور می‌ریزد، در حالی که فرستنده ack موفق گرفته است. |
| persist قبل از دیده شدن | emit منتظر persist نمی‌ماند. کلاینت ممکن است رویدادی ببیند که هرگز ذخیره نشده است. |
| در دسترس بودن رویداد هنگام replay | lag مصرف‌کننده‌ی Kafka: Redis seq را جلو برده، ولی row هنوز در store نیست (جزئیات در بخش ۱۱). |
| اتمیک بودن receiver و sender-sync | دو `DispatchToDevices` جدا با دو INCR جداست. ممکن است یکی موفق شود و دیگری نه. |
| at-least-once برای پیام | پیام فقط در قالب رویدادهای per-device وجود دارد و ذخیره‌سازی مستقلی ندارد. |

---

## ۱۱. ریسک‌ها و نقاط ضعف معماری فعلی

1. **seq قبل از durability تخصیص داده می‌شود.** ترتیب فعلی «اول INCR، بعد emit همزمان با persist غیرهمزمان» است. هر شکستی بعد از INCR یک **gap دائمی** می‌سازد. کلاینتی که realtime رویداد N+1 را گرفته باشد، `lastDeviceEventSeq` را بالاتر از N می‌برد و دیگر هیچ‌وقت N را نمی‌خواهد.
2. **بازنشانی شمارنده با از دست رفتن داده‌ی Redis.** اگر `device_seq:*` پاک شود، شمارنده دوباره از ۱ شروع می‌شود، در حالی که کلاینت `lastDeviceEventSeq=500` دارد:
   - `current(1) ≤ last(500)` است، پس replay انجام نمی‌شود.
   - رویدادهای جدید با seq کوچک‌تر برچسب می‌خورند و کلاینت ممکن است آن‌ها را به‌عنوان تکراری **دور بریزد**.
   - store هم برای یک `(deviceId, seq)` دو row متفاوت خواهد داشت.
   - هیچ مکانیزمی برای هم‌ترازی شمارنده با `max(device_seq)` در store وجود ندارد.
3. **Race در Kafka و store.** کلاینت آفلاین که سریع reconnect کند، ممکن است `current=17` ببیند در حالی که row مربوط به 17 هنوز consume نشده است:
   - اگر 16 موجود باشد ← `nextSeq=16` و `hasMore=false`. رویداد 17 تا reconnect بعدی نمی‌رسد.
   - اگر 18 زودتر از 17 ذخیره شده باشد (به خاطر race goroutineها) ← `nextSeq=18` و رویداد 17 **برای همیشه** از دست می‌رود.
4. **تعداد goroutineها محدود نیست.** هر رویداد × هر دستگاه = یک goroutine emit به‌علاوه‌ی یک goroutine persist که روی `SyncProducer` بلاک می‌شود. backpressure وجود ندارد.
5. **fail-open در دو نقطه:**
   - block check ← پیام به گیرنده‌ای که block کرده می‌رسد.
   - `GetCurrentSeq` در IDENTIFY ← replay انجام نمی‌شود.
6. **ack ارتباطی با seq ندارد.** دستگاه فرستنده (A1) هیچ رویداد seqداری برای پیام خودش نمی‌گیرد. اگر A1 داده‌اش را پاک کند، این پیام در log خودش نیست؛ فقط کپی‌اش در log دستگاه‌های companion هست.
7. **منطق تعیین دستگاه‌ها سمت کلاینت است.** سرور با لیست دستگاه‌های واقعی گیرنده مقایسه نمی‌کند. اگر کلاینت یک دستگاه را جا بیندازد، آن دستگاه پیام را نمی‌گیرد و سرور هم نمی‌فهمد.
8. **رجیستری replay fail-fast است.** event_type ناشناخته در store، replay آن دستگاه را کامل متوقف می‌کند.
9. **کلیدهای Redis TTL ندارند** و با رشد تعداد دستگاه‌ها مدام زیاد می‌شوند.
10. **sender-sync پشت receiver delivery منتظر می‌ماند**، چون اجرا ترتیبی است و `wg.Wait()` دارد.

---

## ۱۲. ناسازگاری بین کد و کامنت‌ها (برای پاک‌سازی)

| محل | کامنت می‌گوید | رفتار واقعی |
|---|---|---|
| `deviceeventstorepublisher/publisher.go` (doc پکیج) | publish همزمان است و emit را gate می‌کند؛ اگر publish شکست بخورد، emit انجام نمی‌شود. | dispatcher آن را async و detached صدا می‌زند و emit مستقل است. |
| `directmessagesend/handler.go` (`dispatchAsyncFanout`) | `senderSync.Dispatch` یک placeholder است و `nil` برمی‌گرداند. | پیاده‌سازی واقعی دارد (`DIRECT_MESSAGE_SYNC` با seq). |
| `domain/event/events.go` (بلوک DeviceSync) | dispatcher رویدادهای realtime را در پنجره‌ی SYNCING بافر و بعد flush می‌کند. | بافری وجود ندارد و realtime مستقیم ارسال می‌شود. |
| `devicesync/service.go` (`OnIdentify`) | — | یک `fmt.Println` دیباگ در مسیر production باقی مانده است. |
| اسم `dispatchAsyncFanout` | async | روی goroutine handler و ترتیبی اجرا می‌شود؛ فقط notification داخلش async است. |

---

## ۱۳. سؤال‌هایی که بازطراحی باید جواب بدهد

- **ترتیب durability:**
  - آیا seq باید **بعد از** persist (یا هم‌زمان و اتمیک با آن) تخصیص داده شود؟ مثلاً تخصیص seq داخل خود store یا یک outbox.
  - آیا emit باید منتظر persist بماند؟ (رفتار قبلی همین بود و حذف شد.)
- **منبع حقیقت شمارنده:** Redis تنها، یا store با Redis به‌عنوان cache؟ بعد از از دست رفتن داده‌ی Redis، شمارنده چطور بازیابی شود؟
- **ترتیب:** آیا persist و emit یک دستگاه باید serialize شوند (مثلاً صف per-device) تا ترتیب Kafka و ترتیب رسیدن به کلاینت تضمین شود؟
- **gap:** آیا کلاینت باید gap را تشخیص دهد و درخواست fill بدهد؟ یا سرور قول «بدون gap» می‌دهد؟
- **پیام به‌عنوان entity:** آیا پیام باید یک‌بار و مستقل از رویدادهای per-device ذخیره شود؟
- **دستگاه فرستنده:** آیا A1 هم باید رویداد seqدار (یا seq داخل ack) بگیرد؟
- **لیست دستگاه‌ها:** آیا سرور باید envelopeها را با لیست واقعی دستگاه‌های گیرنده و فرستنده تطبیق دهد؟
- **Backpressure:** آیا goroutineهای persist باید به یک worker pool محدود منتقل شوند؟
- **سازگاری با اپ‌ها:** فیلدهای `deviceEventSeq`، `DEVICE_EVENT_BATCH`، `DEVICE_SYNC_NEXT` و `lastDeviceEventSeq` قرارداد فعلی کلاینت‌ها هستند. هر تغییری باید additive باشد یا نسخه‌بندی شود.
