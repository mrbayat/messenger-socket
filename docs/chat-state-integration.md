# یکپارچگی gateway با `message-state-service`

> هدف این سند: توضیح **پیاده‌سازی فعلی** ارتباط gateway با `message-state-service` (تیک‌های delivered/seen، شمارش unread، و حالت اولیه‌ی چت‌ها در IDENTIFY)، با ریسک‌ها و محدودیت‌های شناخته‌شده. منبع حقیقت کد است؛ هر جا این سند با کد فرق داشت، کد درست است.

---

## ۱. خلاصه

- gateway **در** `message-state-service` فقط از راه **Kafka** می‌نویسد (topic ِ `message-state`):
  - هر `DIRECT_MESSAGE_DELIVERED_ACK` و `DIRECT_MESSAGE_SEEN_ACK` که cursor ِ کاربر را جلو ببرد، دو رکورد می‌فرستد: یکی روی ردیف خودِ کاربر و یکی روی ردیف فرستنده‌ی پیام (برای تیک).
  - هر `DIRECT_MESSAGE_SEND` ِ موفق و block‌نشده یک `chat-message-new` برای گیرنده می‌فرستد تا unread ِ او بالا برود.
- gateway **از** `message-state-service` فقط از راه **gRPC** (`ChatStateService`) می‌خواند:
  - `GetChatState` برای بررسی تکرار در مسیر ack.
  - `GetChatStates` برای `chatStates` در `IDENTIFY_ACK`، با توکن delta (شامل `pinnedMsgIds[]`، `locked`، `archived`، `pinned`).
  - `DeleteChatState` هنگام clear/delete chat.
  - `PinChatMessage` / `UnpinChatMessage` روی port و handlerهای سوکت `directchat:pin:message` / `directchat:unpin:message` وصل‌اند (unpin هم `messageId` می‌گیرد؛ پین چندتایی است).
  - `LockChat` / `UnlockChat` روی port و handlerهای سوکت `chat:lock` / `chat:unlock` (بعد از RPC موفق، ack با `{chatId, deviceId}` از راه `RouteToUser` به دستگاه‌های خود کاربر).
  - `SetChatArchived` روی handler سوکت `ARCHIVE_CHAT_SYNC` وصل است (`{chatId, archived}` → gRPC → fan-out `{chatId, archived, deviceId}` به دستگاه‌های خود کاربر).
  - `SetChatPinned` روی handler سوکت `PIN_CHAT_SYNC` وصل است (`{chatId, pinned}` → gRPC → fan-out `{chatId, pinned, deviceId}` به دستگاه‌های خود کاربر).
- gateway هیچ state ِ message-state را در Redis نمی‌خواند و نمی‌نویسد. تنها کلید Redis ِ مرتبط، `dm:msgid:*` است که مال خودِ gateway است (بخش ۶).

---

## ۲. نقشه‌ی فایل‌ها

| نقش | فایل |
|---|---|
| port ِ خواندن (gRPC) | `internal/application/port/chat_state_client.go` (`ChatStateClient`) |
| port ِ نوشتن (رویدادها) | `internal/application/port/chat_state_publisher.go` (`ChatStatePublisher`) |
| port ِ batch ِ Kafka | `internal/application/port/kafka_batch_publisher.go` (`KafkaBatchPublisher`) |
| adapter ِ gRPC | `internal/infrastructure/grpc/client/message_state/chat_state_client.go` |
| ساخت رکوردهای Kafka | `internal/application/service/chatstatepublisher/publisher.go` |
| بررسی تکرار + انتشار ack | `internal/application/service/chatstateack/service.go` |
| `messageId` ِ پایدار | `internal/application/service/directmessageid/service.go` و `internal/application/cache/keys/direct_message_keys.go` |
| handler ِ delivered | `internal/interfaces/socketio/handler/directchat/directmessagedeliveredack/handler.go` |
| handler ِ seen | `internal/interfaces/socketio/handler/directchat/directmessageseenack/handler.go` |
| handler ِ send (`chat-message-new`) | `internal/interfaces/socketio/handler/directchat/directmessagesend/handler.go` |
| `chatStates` در IDENTIFY | `internal/interfaces/socketio/identify/chat_states.go` |
| نوع‌های دامنه | `internal/domain/messagestate/{chat_state.go,cursor_ack.go}` |
| نام topic و action ها | `internal/domain/messaging/topics.go` (`TopicMessageState`، `ActionChat*`) |
| قرارداد proto | `proto/message_state/v1/chat_state.proto` |
| سیاست retry | `internal/infrastructure/grpc/method/idempotency.go` |

---

## ۳. قرارداد Kafka

مرجع قرارداد کد سرور است: `message-state-service/src/internal/domain/messaging/actions.go` و `internal/application/messaging/chatstate/router.go`.

- **topic:** `message-state` (`messaging.TopicMessageState`).
- **کلید:** همیشه `data.userId`. سرور رکوردی را که کلیدش با `data.userId` فرق دارد مستقیم به dead-letter می‌فرستد، چون ترتیب پردازش یک چت فقط داخل یک partition تضمین می‌شود. gateway کلید را از همان `UserID` ِ رویداد می‌سازد (`chatstatepublisher.message`).
- **`id` ِ envelope:** `action:msgId`.
- **شکل `data`:** `{ userId, chatId, msgId, deviceId? }`.

| action | روی ردیف | `deviceId` | منبع در gateway |
|---|---|---|---|
| `chat-self-delivered` | کاربرِ ack‌کننده | اجباری | `PublishDelivered` |
| `chat-peer-delivered` | فرستنده‌ی پیام | ممنوع | `PublishDelivered` |
| `chat-self-seen` | کاربرِ ack‌کننده | اجباری | `PublishSeen` |
| `chat-peer-seen` | فرستنده‌ی پیام | ممنوع | `PublishSeen` |
| `chat-message-new` | گیرنده‌ی پیام | ممنوع | `PublishMessageNew` |

«ممنوع» یعنی فیلد باید **نباشد**، نه خالی: تگ `deviceId,omitempty` در `chatstatepublisher` همین را تضمین می‌کند. سرور یک `deviceId` روی cursor ِ peer را رد می‌کند و نبودنش روی cursor ِ self را هم.

`chat-self-seen` در سرور علاوه بر جلو بردن `my_seen`، unread را صفر می‌کند، ولی فقط وقتی `my_seen` واقعاً جلو برود.

---

## ۴. مسیر ack (delivered / seen)

ترتیب در هر دو handler یکی است:

```text
decode → validate → echo به همین socket → chatstateack.Record → (اگر جلو رفت) fan-out به فرستنده (+ برای seen، به دستگاه‌های خودم)
```

- **echo همیشه می‌رود**، حتی برای ack ِ تکراری.
- **`Record`** دو کار می‌کند: بررسی تکرار و، اگر تکرار نبود، انتشار. خروجی‌اش فقط تعیین می‌کند fan-out انجام شود یا نه.
- **انتشار دوگانه در یک `PublishBatch`:** رکورد self روی ردیف خودم و رکورد peer روی ردیف فرستنده، با هم در یک batch (`chatstatepublisher.publishAck`). batch اتمیک نیست؛ ولی ارسال دوباره‌ی هر دو بی‌خطر است، چون سرور cursor را فقط جلو می‌برد. انتشار best-effort است: خطا فقط log می‌شود و `Record` باز هم `true` برمی‌گرداند.
- **بررسی تکرار** (`chatstateack.Service.advanced`):
  - `GetChatState` روی ردیف **خودم** (نه ردیف فرستنده) خوانده می‌شود. چون هر ack ِ منتشرشده هر دو ردیف را با هم می‌نویسد، ackی که روی ردیف من هست به فرستنده هم رسیده است.
  - مقایسه با cursor ِ **هم‌نوع**: `MyDeliveredMsgID` برای delivered و `MySeenMsgID` برای seen. ack تکراری است اگر `CompareV7(msgId, cursor) <= 0`. cursor ِ خالی یعنی جلو رفته.
  - deadline ِ ۲۵۰ms (`checkTimeout`). دلیلش: اتصال `message_state` یک breaker دارد که `DEADLINE_EXCEEDED` را می‌شمارد؛ deadline ِ خیلی تنگ breaker را برای IDENTIFY هم باز می‌کند.
  - **fail-open:** هر خطا یعنی «جلو رفته» و ack منتشر می‌شود. سرور cursor را monotonic نگه می‌دارد، ولی دور انداختن ack ممکن است فرستنده را برای همیشه بدون تیک بگذارد.
- **seen معنای delivered نمی‌دهد.** هر کدام cursor ِ جدای خودش را دارد و gateway از یک seen، delivered نمی‌سازد.

---

## ۵. `chat-message-new`

در `directmessagesend.Handler.handle`:

- فقط وقتی گیرنده فرستنده را block نکرده (`!blocked`).
- بعد از persist ِ موفق، ack و emit ِ گیرنده‌ها، و پیش از `notification.Process`. اگر persist شکست بخورد، publish نمی‌شود.
- **inline**، نه روی `AsyncRunner`: runner وقتی صفش پر است task را بی‌صدا دور می‌ریزد، و unread بدون هیچ ردی کم شمرده می‌شد.
- با timeout ِ ۲s (`messageNewTimeout`). ack قبلاً رفته است؛ این timeout فقط مدت اشغال lane ِ `chat` ِ این socket را محدود می‌کند.
- **best-effort:** خطا فقط یک warn log است و `handle` را شکست نمی‌دهد.
- `msgId` همان `messageId` ِ سرور است، نه `clientMessageId`. resend همان `msgId` را دوباره publish می‌کند و watermark ِ unread در سرور (`IncrementUnread`: `msgId` ِ هم‌سطح یا عقب‌تر شمرده نمی‌شود) جلوی شمارش دوباره را می‌گیرد.

---

## ۶. `messageId` ِ پایدار (`directmessageid`)

- **کلید:** `dm:msgid:{senderUserId}:{clientMessageId}`. scope ِ فرستنده لازم است، چون `clientMessageId` فقط برای یک کلاینت یکتاست.
- **مقدار:** `messageId:timestampMs`.
- **الگوریتم:** `SETNX` با مقدار تازه. اگر کلید ساخته شد، مقدار تازه برمی‌گردد (یک round-trip). اگر از قبل بود، `GET` و همان مقدار قبلی برمی‌گردد (`Reused=true`).
- **TTL:** از `redis.ttl.direct_message_id` در YAML؛ در هر سه محیط `24h`. اعتبارسنجی config مقدار صفر یا منفی را رد می‌کند.
- **fail-open:** هر خطای cache (خطای `SETNX`، خطای `GET`، کلید ِ ناپدیدشده، مقدار ِ خراب) مقدار تازه برمی‌گرداند و یک warn log می‌گذارد.
- handler هم `messageId` و هم `timestamp` را از `Assign` می‌گیرد، پس ack، ردیف‌های store، emit و replay برای resend همه یکی‌اند.

---

## ۷. `chatStates` در IDENTIFY

- کلاینت `chatStatesUpdatedAfterMs` را می‌فرستد: همان `chatStatesNextUpdatedAfterMs` ِ `IDENTIFY_ACK` ِ قبلی. نبودنش یعنی `0`؛ منفی یعنی `BAD_REQUEST` و disconnect.
- **توکن delta:**
  - `0` یعنی همه‌ی چت‌ها؛ مقدار مثبت یعنی فقط چت‌هایی که **اکیداً بعد** از آن تغییر کرده‌اند.
  - سرور توکن بعدی را `DeltaOverlap` (یک دقیقه) عقب‌تر از لحظه‌ی خواندن می‌گذارد، پس یک چت ممکن است در دو IDENTIFY ِ پشت‌سرهم تکرار شود. هر مدخل snapshot ِ کامل یک چت است و تکرار بی‌خطر است.
  - توکن مبهم است: کلاینت فقط ذخیره و برمی‌گرداند. ساعت کلاینت نقشی ندارد.
- **fail-soft** (`fetchChatStates`): روی هر خطا `chatStates` برابر `[]` است و توکن **همان توکن ورودی**؛ IDENTIFY شکست نمی‌خورد و اتصال بعدی همان پنجره را دوباره می‌پرسد.
- **timeout ِ ۳s** (`chatStatesTimeout`)، شُل‌تر از بررسی تکرار، چون cache ِ سرد سرور را وادار به hydrate از Cassandra می‌کند.
- **موازی** با fetch ِ `devices`، در دو goroutine با یک `sync.WaitGroup`؛ ack بعد از هر دو ساخته می‌شود.

---

## ۸. gRPC و breaker

- هر دو RPC (`GetChatState` و `GetChatStates`) روی اتصال مشترک `message_state` ِ connection manager هستند (`manager.MessageState`، env های `MESSAGE_STATE_GRPC_*`). breaker برای هر اتصال یک بار ساخته می‌شود، پس **هر دو RPC یک breaker ِ مشترک دارند**.
- `trip_codes` ِ breaker در هر سه محیط `DEADLINE_EXCEEDED` را هم دارد (`config/*.yaml`، `grpc.resilience.breaker`). پس timeout های پشت‌سرهم در مسیر ack می‌توانند breaker را برای IDENTIFY هم باز کنند، و برعکس.
- هر دو RPC در `method/idempotency.go` idempotent ثبت شده‌اند، پس interceptor ِ retry آن‌ها را روی کدهای `retryable_codes` (امروز `UNAVAILABLE` و `DEADLINE_EXCEEDED`) دوباره می‌فرستد. retry داخل breaker است، پس breaker فقط نتیجه‌ی نهایی را می‌بیند.
- **deadline ِ caller مقدم است:** `ChatStateClient.withTimeout` اگر ctx از قبل deadline داشته باشد، timeout ِ adapter (`grpc.message_state.timeout`) را اعمال نمی‌کند. پس ۲۵۰ms ِ مسیر ack و ۳s ِ IDENTIFY، سقف کل فراخوانی با همه‌ی retry ها هستند.
- خطاها با `grpcinfra.MapError` به sentinel های `port.ErrGRPC*` تبدیل می‌شوند. adapter ورودی ِ نامعتبر (`userID` ِ خالی، توکن منفی) را پیش از RPC با `ErrGRPCInvalidArgument` رد می‌کند.

---

## ۹. ریسک‌ها و محدودیت‌های شناخته‌شده

هیچ‌کدام از این‌ها در این مرحله حل نشده‌اند.

### ۹.۱ اعتماد به `senderId` ِ کلاینت

- **چه می‌شود:** در `DIRECT_MESSAGE_DELIVERED_ACK` و `DIRECT_MESSAGE_SEEN_ACK`، `senderId` و `chatId` از payload می‌آیند. gateway فقط شکلشان را بررسی می‌کند: `senderId` باید uuidv7 باشد و `chatId` یک رشته‌ی ۲۰ تا ۱۰۰ کاراکتری که به شناسه‌ی دو کاربر گره نخورده است (`chatid.Validate`). سرور هم پیش از جلو بردن cursor عضویت را بررسی نمی‌کند. پس یک کاربر احراز‌هویت‌شده می‌تواند:
  - action ِ peer را روی ردیف هر کاربر دلخواه و هر `chatId` ِ دلخواه بنویسد: تیک جعلی، یا یک ردیف ساختگی که در `chatStates` ِ IDENTIFY ِ آن کاربر ظاهر می‌شود.
  - به آن کاربر `DIRECT_MESSAGE_SEEN` یا `DIRECT_MESSAGE_DELIVERED_CONFIRM` بفرستد.
- **اثر:** fan-out از قبل از این پروژه وجود داشت؛ آنچه تازه است نوشتن **ماندگار** روی ردیف دیگران است. ردیف خودِ مهاجم فقط به خودش آسیب می‌زند.
- **راه‌حل احتمالی بعدی:** بررسی عضویت چت (اینکه `senderId` واقعاً طرف دیگر این `chatId` باشد)، در gateway یا در سرور.

### ۹.۲ کم‌شماری unread با ارسال هم‌زمان از دو دستگاه یک فرستنده

- **چه می‌شود:** unread با watermark ِ سرور محافظت می‌شود: `msgId` ِ هم‌سطح یا عقب‌تر از watermark شمرده نمی‌شود. اگر دو دستگاه یک فرستنده هم‌زمان بفرستند و `chat-message-new` ِ پیام جدیدتر زودتر برسد، پیام قدیمی‌تر شمرده نمی‌شود.
- **اثر:** unread ِ گیرنده کمتر از واقعیت می‌شود. یک دستگاه به‌تنهایی این مشکل را ندارد، چون lane ِ `chat` در هر socket FIFO است و `DIRECT_MESSAGE_SEND` روی آن lane است.
- **راه‌حل احتمالی بعدی:** شمارش unread بر اساس مجموعه‌ی `msgId` ها به‌جای watermark، یا ترتیب‌دهی سمت سرور.

### ۹.۳ از دست رفتن `chat-message-new`

- **چه می‌شود:** publish best-effort است؛ اگر Kafka خطا بدهد یا ۲s بگذرد، رکورد فرستاده نمی‌شود.
- **اثر:** unread برای آن پیام کم شمرده می‌شود و فقط یک warn log می‌ماند. retry یا outbox وجود ندارد.
- **راه‌حل احتمالی بعدی:** outbox، یا محاسبه‌ی unread در سرور از روی رویدادهای ماندگار پیام.

### ۹.۴ fail-open ِ `messageId` ِ پایدار

- **چه می‌شود:** اگر resend درست در بازه‌ی خطای Redis برسد، `Assign` مقدار تازه برمی‌گرداند.
- **اثر:** همان مشکل پیش از `directmessageid`، ولی فقط در زمان قطعی: ack و emit ِ resend یک `messageId` ِ تازه دارند، در حالی که ردیف ذخیره‌شده `messageId` ِ اول را دارد.
- **راه‌حل احتمالی بعدی:** برگرداندن payload ِ ذخیره‌شده از store روی کلید idempotency.

### ۹.۵ TTL و پنجره‌ی resend

- **چه می‌شود:** resend ِ دیرتر از `redis.ttl.direct_message_id`، `messageId` ِ تازه می‌گیرد. store هنوز ردیف تکراری نمی‌سازد.
- **اثر:** همان ناهمخوانی ِ بخش ۹.۴، برای resend های خیلی دیر.
- **راه‌حل احتمالی بعدی:** TTL دست‌کم برابر طولانی‌ترین پنجره‌ی resend ِ کلاینت نگه داشته شود؛ این پنجره باید با تیم کلاینت مستند شود.

### ۹.۶ تأیید تکراری

- **چه می‌شود:** بررسی تکرار fail-open است و ackهای هم‌زمان از دو دستگاه هر دو ممکن است پیش از ثبتِ دیگری خوانده شوند.
- **اثر:** فرستنده ممکن است برای یک cursor دو بار `DIRECT_MESSAGE_DELIVERED_CONFIRM` یا `DIRECT_MESSAGE_SEEN` بگیرد. سرور cursor را عقب نمی‌برد، پس state خراب نمی‌شود.
- **راه‌حل احتمالی بعدی:** هیچ؛ کلاینت باید تیک ِ غیرجلوتر را نادیده بگیرد (در `frontend-socket-events.md` مستند است).

### ۹.۷ block check ِ fail-open

- **چه می‌شود:** `userblock.Service.IsBlocked` یک `SISMEMBER` روی Redis است. اگر خطا بدهد، handler ِ send پیام را block‌نشده فرض می‌کند.
- **اثر:** در زمان خطا پیام به گیرنده‌ای که فرستنده را block کرده می‌رسد، `chat-message-new` منتشر می‌شود و unread ِ او بالا می‌رود.
- **راه‌حل احتمالی بعدی:** تصمیم محصول؛ کد عمداً fail-open است (کامنت handler).

### ۹.۸ کلیدهای قدیمی `message_state:*` در Redis

- **چه می‌شود:** کد دیگر hash ِ قدیمی `message_state:{userId}` را نه می‌خواند نه می‌نویسد.
- **اثر:** کلیدهای مانده در Redis ِ محیط‌ها فقط حافظه می‌گیرند.
- **راه‌حل احتمالی بعدی:** پاک‌سازی توسط ops؛ سیستم migration نداریم.
