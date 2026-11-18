# متغیرهای محیطی (`.env`)

این سند تمام متغیرهایی را توضیح می‌دهد که gateway از `.env` و محیط سیستم می‌خواند. منبع حقیقت کد است: `internal/infrastructure/config/` و لیست `envKeys` در `config.go`. فایل `.env.example` یک قالب محلی است و بعضی کلیدهای اجباری (مثل `MEDIA_GRPC_*` و `MESSAGE_STATE_GRPC_*`) را ندارد.

## بارگذاری

- فایل `.env` در cwd فرایند خوانده می‌شود (اگر نباشد، فقط OS env).
- مقدار **محیط سیستم همیشه بر `.env` غالب است**.
- کلیدهای اجباری یا نامعتبر در `Validate()` استارت را قطع می‌کنند (fail-fast).
- چند دسته (IDENTIFY، bootstrap، JWT، rate limit، grace توکن) validate سخت ندارند؛ مقدار نامعتبر نرم‌اصلاح می‌شود یا fail-closed است.

**قالب‌ها**

| نوع | مثال |
|---|---|
| مدت Go | `5s`, `3m`, `100ms`, `25s` |
| لیست CSV | `host1:9092,host2:9092` |
| bool | `true` / `false` |

---

## ۱. اپ

| متغیر | اجباری | پیش‌فرض | توضیح |
|---|---|---|---|
| `APP_NAME` | بله | — | نام سرویس برای لاگ/متریک. خالی → استارت fail. |
| `APP_ENV` | بله | — | محیط (`development`, `staging`, `production`, …). فقط برچسب است. |
| `APP_PORT` | بله | — | پورت HTTP/Socket.IO. باید `1..65535` باشد. با `EXPOSE` داکر لزوماً یکی نیست. |

---

## ۲. OpenTelemetry

`OTEL_SERVICE_NAME` و `OTEL_EXPORTER_OTLP_ENDPOINT` اجباری‌اند. بقیه پیش‌فرض دارند.

| متغیر | اجباری | پیش‌فرض | توضیح |
|---|---|---|---|
| `OTEL_SERVICE_NAME` | بله | `websocket-gateway` | نام سرویس در trace/metric. |
| `OTEL_SERVICE_NAMESPACE` | خیر | `messaging` | فضای نام resource. |
| `OTEL_SERVICE_VERSION` | خیر | `0.0.0` | نسخه resource. |
| `OTEL_DEPLOYMENT_ENVIRONMENT` | خیر | `dev` | محیط استقرار در resource. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | بله | `http://localhost:4317` | آدرس collector. طرح `http://`/`https://` برای تشخیص TLS برداشته می‌شود و به `host:port` تبدیل می‌شود. |
| `OTEL_EXPORTER_OTLP_INSECURE` | خیر | `true` | اتصال بدون TLS به collector. |
| `OTEL_EXPORTER_OTLP_HEADERS` | خیر | خالی | هدرهای OTLP به صورت `k=v,k2=v2`. |
| `OTEL_TRACES_SAMPLER_ARG` | خیر | `1.0` | نسبت نمونه‌برداری trace، `0.0..1.0`. |
| `OTEL_METRIC_EXPORT_INTERVAL` | خیر | `15000` (اگر ≤0) | فاصله export متریک بر حسب **میلی‌ثانیه**. |
| `OTEL_EXPORT_TIMEOUT` | خیر | `10000` (اگر ≤0) | timeout ارسال OTLP بر حسب **میلی‌ثانیه**. |

---

## ۳. Redis

برای session، adapter سوکت، directed routing، rate-limit L2 و کش‌های درونی.

| متغیر | اجباری | پیش‌فرض | توضیح |
|---|---|---|---|
| `REDIS_ADDR` | بله | — | `host:port`. |
| `REDIS_PASSWORD` | خیر | خالی | در dev می‌تواند خالی باشد. |
| `REDIS_DB` | بله (عدد ≥0) | — | ایندکس دیتابیس. باید `≥ 0`. |
| `REDIS_POOL_SIZE` | بله | — | سقف اتصال. باید `> 0`. |
| `REDIS_MIN_IDLE_CONNS` | بله | — | اتصال بیکار حداقل. باید `0..REDIS_POOL_SIZE`. |

---

## ۴. Kafka

یک consumer group برای همه topicهای inbound. Topicها در env نیستند؛ در `internal/domain/messaging/topics.go` ثابت‌اند.

| متغیر | اجباری | پیش‌فرض | توضیح |
|---|---|---|---|
| `KAFKA_BROKERS` | بله | — | CSV آدرس broker. |
| `KAFKA_CLIENT_ID` | بله | — | هویت کلاینت روی کلاستر. |
| `KAFKA_CONSUMER_GROUP` | بله | — | یک group برای همه handlerها. |
| `KAFKA_SASL_ENABLED` | خیر | `false` | اگر `true`، مکانیزم و یوزر/پسورد اجباری می‌شوند. |
| `KAFKA_SASL_MECHANISM` | اگر SASL روشن | — | فقط `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`. |
| `KAFKA_SASL_USERNAME` | اگر SASL روشن | — | نام کاربری. |
| `KAFKA_SASL_PASSWORD` | اگر SASL روشن | — | رمز. |
| `KAFKA_TLS_ENABLED` | خیر | `false` | TLS به broker. معمولاً با SASL در prod. |
| `KAFKA_TLS_INSECURE_SKIP_VERIFY` | خیر | `false` | رد کردن verify گواهی. فقط برای تست. |

---

## ۵. بافر نوتیفیکیشن Kafka

بافر داخل‌حافظه برای publishهای `send-notification`. هر اینستنس جدا است.

| متغیر | اجباری | پیش‌فرض | توضیح |
|---|---|---|---|
| `NOTIFICATION_BUFFER_SIZE` | خیر (validate >0) | `100` | سقف پیام قبل از flush فوری. عدد خام، نه duration. |
| `NOTIFICATION_BUFFER_FLUSH_INTERVAL` | خیر | `200` | تیکر flush بر حسب **میلی‌ثانیه**. |
| `NOTIFICATION_BUFFER_SHUTDOWN_TIMEOUT` | خیر | `5` | مهلت flush نهایی هنگام stop بر حسب **ثانیه**. |

---

## ۶. NATS

حضور دستگاه و ایونت‌های media. `NATS_URL` اجباری است؛ بقیه پیش‌فرض دارند مگر خلافش ذکر شود.

| متغیر | اجباری | پیش‌فرض | توضیح |
|---|---|---|---|
| `NATS_URL` | بله | — | CSV آدرس سرور، مثلاً `nats://localhost:4222`. |
| `NATS_CLIENT_NAME` | بله | `socket-gateway` | نام اتصال. |
| `NATS_USER` / `NATS_PASSWORD` | خیر | خالی | یا هر دو خالی، یا هر دو پر. با `NATS_TOKEN` همزمان ممنوع. |
| `NATS_TOKEN` | خیر | خالی | احراز هویت جایگزین user/pass. |
| `NATS_CONNECT_TIMEOUT_SEC` | خیر | `10` | timeout اتصال، ثانیه، باید `> 0`. |
| `NATS_RECONNECT_WAIT_SEC` | خیر | `2` | فاصله reconnect، ثانیه، باید `> 0`. |
| `NATS_MAX_RECONNECTS` | خیر | `-1` | `-1` = بی‌نهایت. باید `≥ -1`. |
| `NATS_PING_INTERVAL_SEC` | خیر | `20` | پینگ کلاینت، ثانیه، باید `> 0`. |
| `NATS_CONSUMER_QUEUE_GROUP` | بله | `socket-gateway` | queue group مشترک همه SubjectHandlerها (معادل consumer group). |
| `NATS_SUBJECT_DEVICE_HEARTBEAT` | بله | `presence.device.heartbeat` | HEARTBEAT → سرویس presence. |
| `NATS_SUBJECT_DEVICE_ONLINE` | بله | `presence.device.online` | IDENTIFY → presence. |
| `NATS_SUBJECT_DEVICE_OFFLINE` | بله | `presence.device.offline` | disconnect → presence. |
| `NATS_SUBJECT_USER_PRESENCE` | بله | `presence.user` | inbound ONLINE/OFFLINE کاربر → fan-out سوکت. |
| `NATS_MEDIA_EVENT_SUBJECT` | بله | `media.events.>` | wildcard ایونت‌های SFU (کیفیت تماس و لاگ). |

---

## ۷. Socket.IO

| متغیر | اجباری | پیش‌فرض | توضیح |
|---|---|---|---|
| `SOCKETIO_PATH` | بله | — | مسیر Engine.IO؛ باید با `/` شروع شود. معمولاً `/socket.io/`. |
| `SOCKETIO_PING_INTERVAL` | بله | — | پینگ سرور به کلاینت. باید `> 0`. |
| `SOCKETIO_PING_TIMEOUT` | بله | — | مهلت پاسخ پینگ. باید `> 0` و **کوچک‌تر از** `SOCKETIO_PING_INTERVAL`. |
| `SOCKETIO_MAX_HTTP_BUFFER_SIZE` | بله | — | سقف بایت فریم HTTP polling (حتی در websocket-only). باید `> 0`. |
| `SOCKETIO_TRANSPORT_WEBSOCKET_ONLY` | خیر | — | اگر `true` فقط websocket؛ polling خاموش. |
| `SOCKETIO_CORS_ALLOWED_ORIGINS` | بله | — | CSV origin یا `*`. |
| `SOCKETIO_CORS_ALLOW_CREDENTIALS` | خیر | — | کوکی/کرِدنشیال CORS. |
| `SOCKETIO_ADAPTER_CHANNEL_PREFIX` | بله | — | پیشوند کانال Redis adapter برای چند اینستنس. |

---

## ۸. کلاینت‌های gRPC

هر downstream یک بلوک با پیشوند خودش دارد. فیلدهای مشترک:

| پسوند | اجباری | توضیح |
|---|---|---|
| `_HOST` | بله | هاست. |
| `_PORT` | بله | `1..65535`. |
| `_API_KEY` | خیر | هدر `x-api-key`. خالی = تزریق نمی‌شود (معمولاً فقط dev). |
| `_TIMEOUT` | بله | deadline هر RPC، duration، باید `> 0`. |
| `_KEEPALIVE_TIME` | بله | فاصله PING روی استریم فعال، باید `> 0`. |
| `_KEEPALIVE_TIMEOUT` | بله | مهلت پاسخ PING؛ باید `> 0` و **کوچک‌تر از** `_KEEPALIVE_TIME`. |
| `_KEEPALIVE_PERMIT_WITHOUT_STREAM` | خیر | پیش‌فرض `false`. اگر `true` روی اتصال بیکار هم PING می‌زند؛ سرور پیش‌فرض gRPC این را رد می‌کند (`ENHANCE_YOUR_CALM`). فقط اگر سرور صریحاً اجازه بدهد. |
| `_INSECURE` | خیر | `true` = بدون TLS (dev). |

**سرویس‌ها (همه در استارت validate می‌شوند):**

| پیشوند | نقش |
|---|---|
| `USER_PRESENCE_GRPC_*` | آنلاین بودن کاربر (`IsUserOnline`). Device online/heartbeat/offline روی NATS است. |
| `USER_ACCOUNT_GRPC_*` | حریم خصوصی و تنظیمات نوتیفیکیشن. |
| `MEDIA_GRPC_*` | SFU: ساخت اتاق، WebRTC transport، produce/consume، mute، TURN. **در `.env.example` نیست ولی برای بوت لازم است.** |
| `USER_DEVICE_CACHE_GRPC_*` | رفرش کش لیست دستگاه‌ها. |
| `DEVICE_EVENT_STORE_GRPC_*` | `LoadBatch` برای replay همگام‌سازی دستگاه. |
| `MESSAGE_STATE_GRPC_*` | `ChatStateService`: بررسی تکرار در ack و `chatStates` ِ IDENTIFY. **در `.env.example` نیست ولی برای بوت لازم است.** |
| `GROUP_GRPC_*` | `GetGroupConfig` / `GetGroupMembers` (سرویس گروه، s2s). |
| `GROUP_MESSAGING_GRPC_*` | s2s به group-messaging-service (`SendGroupMessage`, `GetSenderKeys`, `GetGroupFence`, `PutSenderKeys`, `DeleteGroupMessage`, `EditGroupMessage`). |

---

## ۹. Resilience گلوبال gRPC

پیش‌فرض همه کلاینت‌ها. هر سرویس می‌تواند با `<PREFIX>_RESILIENCE_*` همان پسوند را override کند.

پیشوندهای override که واقعاً bind می‌شوند: `USER_PRESENCE_GRPC`, `USER_ACCOUNT_GRPC`, `MEDIA_GRPC`, `USER_DEVICE_CACHE_GRPC`, `DEVICE_EVENT_STORE_GRPC`, `GROUP_GRPC`, `GROUP_MESSAGING_GRPC`.  
`MESSAGE_STATE_GRPC` فعلاً فقط پیش‌فرض گلوبال را می‌گیرد مگر کلیدش به binder اضافه شود.

متدهای idempotent روی همه `RETRYABLE_CODES` retry می‌شوند؛ متدهای غیرidempotent media (Create*/Produce/Consume) فقط روی `UNAVAILABLE`.

### Retry (`GRPC_RESILIENCE_RETRY_*`)

| متغیر | پیش‌فرض | توضیح |
|---|---|---|
| `..._ENABLED` | `true` | روشن/خاموش retry. |
| `..._MAX_ATTEMPTS` | `4` | حداقل `1`. |
| `..._INITIAL_BACKOFF` | `100ms` | باید `> 0`. |
| `..._MAX_BACKOFF` | `2s` | باید `≥ INITIAL_BACKOFF`. |
| `..._BACKOFF_MULTIPLIER` | `2.0` | باید `≥ 1`. |
| `..._JITTER` | `full` | `full` \| `decorrelated` \| `none`. |
| `..._PER_ATTEMPT_TIMEOUT` | `0s` | `0` = فقط deadline کالر. باید `≥ 0`. |
| `..._RETRYABLE_CODES` | `UNAVAILABLE,DEADLINE_EXCEEDED` | CSV کد gRPC به صورت `UPPER_SNAKE`. حداقل یکی. |

### Circuit breaker (`GRPC_RESILIENCE_BREAKER_*`)

| متغیر | پیش‌فرض | توضیح |
|---|---|---|
| `..._ENABLED` | `true` | روشن/خاموش breaker. |
| `..._FAILURE_THRESHOLD` | `5` | شکست‌های متوالی Closed → Open. `≥ 1`. |
| `..._SUCCESS_THRESHOLD` | `2` | موفقیت Half-Open → Closed. `≥ 1`. |
| `..._OPEN_TIMEOUT` | `10s` | cooldown قبل از probe. `> 0`. |
| `..._HALF_OPEN_MAX_REQUESTS` | `1` | حداکثر probe همزمان. `≥ 1`. |
| `..._REQUEST_TIMEOUT` | `0s` | timeout اضافه روی هر call؛ `0` = فقط deadline کالر. |
| `..._TRIP_CODES` | `UNAVAILABLE,DEADLINE_EXCEEDED,INTERNAL,UNKNOWN,DATA_LOSS,RESOURCE_EXHAUSTED` | کدهایی که شکست breaker حساب می‌شوند. خطاهای بیزنس مثل `NOT_FOUND` عمداً نیستند. |

مثال override فقط برای media:

```env
MEDIA_GRPC_RESILIENCE_RETRY_MAX_ATTEMPTS=2
MEDIA_GRPC_RESILIENCE_BREAKER_FAILURE_THRESHOLD=3
MEDIA_GRPC_RESILIENCE_BREAKER_OPEN_TIMEOUT=5s
```

---

## ۱۰. Async runner

استخر worker برای کارهای fire-and-forget (مثلاً cache-warmup در IDENTIFY). صف پر → drop.

| متغیر | اجباری | پیش‌فرض | توضیح |
|---|---|---|---|
| `ASYNC_RUNNER_TASK_TIMEOUT` | بله | — | لغو تسک طولانی. باید `> 0`. |
| `ASYNC_RUNNER_SHUTDOWN_GRACE` | بله | — | مهلت drain هنگام خاموشی. باید `> 0`. |
| `ASYNC_RUNNER_WORKERS` | بله | — | تعداد worker. باید `> 0`. |
| `ASYNC_RUNNER_QUEUE_SIZE` | بله | — | عمق صف. باید `> 0`. |

---

## ۱۱. Device replay و bootstrap

`DEVICE_REPLAY_BATCH_SIZE` در validate باید `> 0` باشد. بقیه bootstrap در استارت fail نمی‌شوند؛ مقدار ≤0 در composition root به پیش‌فرض برمی‌گردد.

| متغیر | پیش‌فرض واقعی در `Load()` | توضیح |
|---|---|---|
| `DEVICE_REPLAY_BATCH_SIZE` | `100` | اندازه صفحه replay (سرویس store مالک صفحه است؛ این کلید سازگاری است). |
| `BOOTSTRAP_SCOPE_LAST_MESSAGE_COUNT` | `30` | تعداد پیام اخیر هر چت در scope bootstrap. |
| `CHATS_BATCH_SIZE` | `5` | تعداد چت در هر batch انتقال. `totalBatches = ceil(chatsCount / این مقدار)`. |
| `BOOTSTRAP_ESTIMATED_SECONDS_PER_BATCH` | `1.2` | ضریب ثانیه برای `estimatedDuration` کلاینت وب. اعشار مجاز. |
| `BOOTSTRAP_ESTIMATED_DURATION_MAX` | `10` | سقف ثانیه برای `estimatedDuration`. |
| `BOOTSTRAP_TIMEOUT` | `5` | ثانیه‌ای که کلاینت بعد از `bootstrap:started` صبر کند (`bootstrapTimeout`). |

---

## ۱۲. IDENTIFY (advisory برای کلاینت)

در `IDENTIFY_ACK.config` به کلاینت تبلیغ می‌شود. استارت را fail نمی‌کند؛ مقدار غیرمثبت heartbeat/delay و سقف شمارهٔ contacts در provider نرم‌اصلاح می‌شود.

| متغیر | پیش‌فرض | توضیح |
|---|---|---|
| `IDENTIFY_HEARTBEAT_INTERVAL_MS` | `30000` | پایه فاصله HEARTBEAT (ms). سرور بعداً jitter `[100,999]` اضافه می‌کند. |
| `IDENTIFY_INITIAL_DELAY_MS` | `1000` | اولین تأخیر reconnect کلاینت (ms). |
| `IDENTIFY_MAX_DELAY_MS` | `30000` | سقف backoff reconnect (ms). |
| `IDENTIFY_BACKOFF_MULTIPLIER` | `2` | ضریب رشد تأخیر. اعشار مجاز. |
| `IDENTIFY_JITTER_PERCENTAGE` | `20` | درصد jitter ± روی backoff. |
| `IDENTIFY_MAX_ATTEMPTS` | `0` | سقف تلاش reconnect. **`0` = نامحدود** (این یکی نرم‌اصلاح نمی‌شود). |
| `IDENTIFY_CONTACTS_MAX_PHONE_NUMBERS` | `300` | سقف شماره در یک درخواست sync contacts (`config.contacts.maxPhoneNumbers`). |
| `IDENTIFY_DIRECT_MESSAGE_EDIT_WINDOW_MINUTES` | `30` | تا چند دقیقه بعد از ارسال، پیام چت direct قابل ادیت است (`config.chat.directMessageEditWindowMinutes`). مقدار `0` یا نبودن کلید = `30`. |
| `IDENTIFY_GROUP_MESSAGE_INFO_WINDOW_DAYS` (yaml: `identify.group_message_info_window_days`) | `7` | تا چند روز بعد از ثبت پیام گروه، کلاینت می‌تواند `group:message:info` بزند (`config.chat.groupMessageInfoWindowDays`). مقدار `0` یا نبودن کلید = `7`. |
| `IDENTIFY_FILE_RETENTION_DAYS` (yaml: `identify.file_retention_days`) | `60` | تا چند روز فایل‌های آپلودشدهٔ چت روی سرور می‌مانند و قابل دسترس‌اند (`config.chat.fileRetentionDays`). مقدار `0` یا نبودن کلید = `60`. |
| `IDENTIFY_CALL_INCOMING_MISSED_AFTER_SECONDS` (yaml: `identify.call_incoming_missed_after_seconds`) | `120` | چند ثانیه بعد از شروع تماس (`timestamp` در `call:incoming`)، کلاینت `call:incoming:offline` دریافتی در `DEVICE_EVENT_BATCH` را بدون پرسیدن `call:status` مستقیم missed نشان دهد (`config.call.incomingMissedAfterSeconds`). مقدار `0` یا نبودن کلید = `120`. |

برای retry حدود ۱ ثانیه و سقف ۲ ثانیه: `IDENTIFY_INITIAL_DELAY_MS=1000` و `IDENTIFY_MAX_DELAY_MS=2000`.

---

## ۱۳. Auth و JWT

Validate سخت ندارند.

| متغیر | پیش‌فرض | توضیح |
|---|---|---|
| `ACCESS_TOKEN_EXPIRY_GRACE_PERIOD` | `3m` | بعد از انقضای access token، سوکت هنوز ایونت می‌پذیرد و `auth:access-token:expired` می‌فرستد. بعد از این پنجره disconnect اجباری است. قالب Go duration. |
| `JWT_MOBILE_ACCESS_SECRET` | خالی | HMAC HS256 برای `auth:access-token:resume`. باید با سرویس auth موبایل یکی باشد. **خالی = هر resume رد می‌شود (fail-closed).** اگر resume استفاده نمی‌شود می‌توان خالی گذاشت. |

---

## ۱۴. Rate limit

روی استارت validate نمی‌شود. اگر Redis نرسد **fail-open** است. نگاشت ایونت → دسته در کد است (`provideRateLimitRegistry`)؛ اینجا فقط اعداد هر دسته.

### موتور

| متغیر | پیش‌فرض | توضیح |
|---|---|---|
| `RATELIMIT_ENABLED` | `true` | خاموش = middleware نصب نمی‌شود. |
| `RATELIMIT_LEASE_BATCH` | `8` | توکن‌های L2 که در هر miss به L1 اجاره می‌شود. `1` = سخت‌گیرانه. |
| `RATELIMIT_LEASE_TTL` | `1s` | عمر اجاره L1. |
| `RATELIMIT_L2_TIMEOUT` | `50ms` | deadline هر تماس Redis؛ timeout → fail-open. |
| `RATELIMIT_KEY_TTL` | `10m` | انقضای کلید bucket بیکار در Redis. |
| `RATELIMIT_L1_MAX_KEYS` | `1000000` | سقف حافظه L1. |
| `RATELIMIT_L1_SWEEP_INTERVAL` | `30s` | جاروی entry منقضی L1. |
| `RATELIMIT_IP_MULTIPLIER` | `3` | سقف per-IP نسبت به per-user (`≥ 1`). |
| `RATELIMIT_USER_ID_HEADER` | `X-User-Id` | هدر fallback هویت. معمولاً از session خوانده می‌شود. |
| `RATELIMIT_REAL_IP_HEADER` | `X-Real-Ip` | هدر IP. |
| `RATELIMIT_REJECT_ON_MISSING_USER` | `true` | هویت خالی → قطع اتصال به‌جای limit روی کلید خالی. |
| `RATELIMIT_DENY_LOG_SAMPLE_N` | `100` | لاگ ۱ از N رد. `≤1` = همه. |
| `RATELIMIT_FAIL_OPEN_LOG_SAMPLE_N` | `20` | لاگ ۱ از N fail-open. |

### ظرفیت هر دسته (`CAPACITY` = burst، `REFILL_PER_SEC` = نرخ پایدار)

| متغیرها | پیش‌فرض | ایونت‌های نمونه |
|---|---|---|
| `RATELIMIT_SEND_*` | `10` / `5` | `DIRECT_MESSAGE_SEND` |
| `RATELIMIT_MUTATE_*` | `5` / `1` | edit / delete / pin / archive |
| `RATELIMIT_SIGNAL_*` | `30` / `20` | receipt، typing، presence، heartbeat |
| `RATELIMIT_READ_*` | `5` / `1` | `GET_*_DEVICES` (هزینه ۲) |
| `RATELIMIT_ROOM_*` | `10` / `2` | chat join/leave، IDENTIFY، `DEVICE_SYNC_NEXT`، چرخه تماس |
| `RATELIMIT_AUTH_*` | `5` / `0.5` | `auth:access-token:resume` — باید جا برای refresh واقعی بماند |
| `RATELIMIT_BOOTSTRAP_*` | `30` / `5` | request/accept/completed bootstrap |
| `RATELIMIT_BOOTSTRAP_TRANSFER_*` | `200` / `50` | batch + `get:conversions` + `session:info` |
| `RATELIMIT_CALL_INIT_*` | `5` / `1` | `call:start` (هزینه ۲) |
| `RATELIMIT_CALL_SIGNAL_*` | `30` / `10` | mute / produce / consume / get-producers |
| `RATELIMIT_DEFAULT_*` | `0` / `0` | ایونت لیست‌نشده. **`0` = بدون سقف** |

جزئیات الگوریتم: `internal/infrastructure/ratelimit/README.md`.

---

## ۱۵. Directed routing

ارسال سوکت بین نودها (رجیستری Dragonfly/Redis + inbox pub/sub). همه در `Validate()` چک می‌شوند.

| متغیر | پیش‌فرض | توضیح |
|---|---|---|
| `ROUTING_NODE_ID` | خالی | شناسه پایدار این فرایند. خالی → `hostname` + پسوند تصادفی کوتاه در بوت. در چند replica باید یکتا باشد. |
| `ROUTING_INBOX_SHARDS` | `4` | تعداد ساب‌کانال inbox هر نود. `≥ 1`. |
| `ROUTING_INBOX_QUEUE_SIZE` | `2048` | عمق صف هر shard. پر → drop-and-report. `≥ 1`. |
| `ROUTING_LEASE_TTL` | `15s` | عمر lease نود در رجیستری. `> 0`. |
| `ROUTING_LEASE_RENEW` | `5s` | فاصله تمدید. باید `> 0` و `≤ LEASE_TTL/2` (حداقل دو تمدید در هر TTL). |
| `ROUTING_REAP_GRACE` | `10s` | مهلت قبل از reap نود مرده. `> 0`. |
| `ROUTING_REAP_SCAN` | `10s` | فاصله اسکن reaper. `> 0`. |
| `ROUTING_REAP_LOCK_TTL` | `20s` | قفل distributed reaper. `> 0`. |
| `ROUTING_CONN_TTL` | `60s` | TTL نشست در رجیستری. باید **بزرگ‌تر از** `LEASE_TTL` و `≥ MIN_TTL_FACTOR × max(CONN_REFRESH_WINDOW, EXPECTED_CLIENT_HEARTBEAT)`. |
| `ROUTING_CONN_REFRESH_WINDOW` | `5s` | دسته refresh TTL نشست. `> 0`. |
| `ROUTING_EXPECTED_CLIENT_HEARTBEAT` | `30s` | ضربان HEARTBEAT کلاینت که استقرار با آن کار می‌کند. با `IDENTIFY_HEARTBEAT_INTERVAL_MS` هماهنگ نگه دارید. `> 0`. |
| `ROUTING_MIN_TTL_FACTOR` | `2` | ضریب حداقل `CONN_TTL`. در validate حداقل ۲ اعمال می‌شود. |
| `ROUTING_RESOLVE_CACHE_TTL` | `2s` | کش محل سوکت (بدون invalidation). `> 0`. |
| `ROUTING_RESOLVE_CACHE_MAX` | `100000` | سقف entry کش resolve. `≥ 1`. |
| `ROUTING_DEDUP_TTL` | `30s` | ضدتکرار `messageId\|socketId`. `> 0`. |
| `ROUTING_DEDUP_MAX` | `1000000` | سقف جدول dedup. `≥ 1`. |

طراحی: `docs/directed-routing-design.md`.

---

## ۱۶. کلیدهایی که secret هستند

این‌ها را در git نگذارید؛ در CI/secret store نگه دارید:

- `REDIS_PASSWORD`
- `KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD`
- `NATS_USER` / `NATS_PASSWORD` / `NATS_TOKEN`
- همه `*_GRPC_API_KEY`
- `JWT_MOBILE_ACCESS_SECRET`
- `OTEL_EXPORTER_OTLP_HEADERS` اگر توکن دارد

---

## ۱۷. حداقل برای بالا آمدن محلی

علاوه بر مقادیر `.env.example` باید بلوک‌های **`MEDIA_GRPC_*`** و **`MESSAGE_STATE_GRPC_*`** را هم پر کنید (همان شکل `USER_PRESENCE_GRPC_*`). بدون آن‌ها `config.Validate()` استارت را قطع می‌کند. `GROUP_GRPC_*` هم بعد از این فاز اجباری است (در `.env.example` هست).
