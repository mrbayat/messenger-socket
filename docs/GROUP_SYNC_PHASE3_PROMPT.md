# فاز ۳ (`new-apigateway-socket`) — پیاده‌سازی کامل `group:sync` (Domain، Port، gRPC Client، UseCase، Handler، Concurrency و Wiring)

## هدف فاز ۳

پیاده‌سازی کامل، حرفه‌ای و تمیز قابلیت `group:sync` روی gRPC Server Streaming با رعایت کامل معماری لایه‌ای پروژه (`domain` ← `application` ← `infrastructure` & `interfaces`)، مدیریت هم‌زمانی per-socket (تا ۵ استریم هم‌زمان)، مدیریت Disconnect/Context/Timeout/Panic Guard، و سیم‌کشی کامل در `cmd/gateway/`.

**محدودیت‌های اکید این فاز:**
- فعلاً Event `group:sync:status` اضافه **نشود**؛ خروجی‌ها فقط شامل `group:sync:batch`، `group:sync:done` و `group:sync:error` روی کانال `"message"` و envelope استاندارد `{event, status, data}` با کلیدهای `camelCase` باشند.
- Gateway هیچ منطق Coalescing، تغییر ترتیب، حذف رکورد یا محاسبهٔ `nextCursor` از آخرین Item انجام **ندهد**؛ `nextCursor`، `hasMore` و `resyncRequired` عیناً از پاسخ GMS منتقل شوند.
- هر `batch` بلافاصله پس از دریافت از GMS روی سوکت ارسال شود؛ Gateway نباید Batchها را در حافظه جمع‌آوری کند.
- پیام‌های زندهٔ `group:receive:message` بدون هیچ تغییر یا بافرینگ اضافه باقی بمانند.
- به سرویس `group-messaging-service` دست نزن.
- مستندات (`docs/ARCHITECTURE.md`) و پوشش تست‌های تکمیلی `-race` در فاز ۴ تکمیل می‌شوند؛ اما در همین فاز نیز تست‌های پایهٔ پکیج‌های جدید و تست‌های موجود (`ratelimit_registry_test.go`, `cmd/gateway`) باید سبز باشند.

---

## وظایف فاز ۳

### ۱. لایهٔ Domain (`internal/domain/event/events.go` و `internal/domain/groupmessaging/`)
- در `internal/domain/event/events.go`:
  - ثابت‌های زیر را اضافه کن:
    - `GroupSync = "group:sync"`
    - `GroupSyncBatch = "group:sync:batch"`
    - `GroupSyncDone = "group:sync:done"`
    - `GroupSyncError = "group:sync:error"`
- در `internal/domain/groupmessaging/types.go`:
  - مدل‌های خالص دامنه (بدون وابستگی به protobuf یا gRPC):
    - `SyncGroupCursor` (`GroupID`, `LastMessageID`)
    - `SyncRequest` (`UserID`, `DeviceID`, `Groups []SyncGroupCursor`)
    - `SyncMessageItem` (`MessageID`, `SentAtMs`, `MessageType`, `SenderUserID`, `SenderDeviceID`, `Epoch`, `Ciphertext`, `TargetMessageID`, `Revision`)
    - `SyncBatch` (`GroupID`, `Items []SyncMessageItem`, `NextCursor`)
    - `SyncGroupStatus` (`GroupID`, `Status`, `HasMore`, `NextCursor`, `ResyncRequired`)
- در `internal/domain/groupmessaging/wire.go`:
  - `SyncPayload` برای ورودی `group:sync`:
    ```json
    {
      "requestId": "<uuidv7>",
      "groups": [
        { "groupId": "<uuidv7>", "lastMessageId": "<timeuuid or empty>" }
      ]
    }
    ```
  - `Validate(maxGroups int) error`:
    - `requestId` الزامی و باید **UUIDv7** معتبر باشد (`validate.UUIDv7("requestId", ...)`).
    - `groups` پس از dedup (بر اساس `groupId` با حفظ ترتیب first-seen) باید بین `1..maxGroups` باشد.
    - هر `groupId` باید UUIDv7 معتبر باشد.
    - هر `lastMessageId` اگر غیرخالی بود باید TIMEUUID معتبر باشد (`validate.TIMEUUID(...)`).
  - مدل‌های JSON خروجی (`camelCase`، آرایه‌ها هرگز `null` نباشند و `ciphertext` به‌صورت standard base64 مثل سایر پیام‌های گروهی):
    - `SyncBatchData`: `{ requestId, groupId, items, nextCursor }`
    - `SyncDoneData`: `{ requestId, groups: [{ groupId, status, hasMore, nextCursor, resyncRequired }] }`
    - `SyncErrorData`: `{ requestId, code }` (مثلاً `TOO_MANY_CONCURRENT_SYNCS`، `TIMEOUT`، `BAD_REQUEST`، `INTERNAL_ERROR`)

---

### ۲. Port و gRPC Streaming Client (`internal/application/port/` و `internal/infrastructure/grpc/client/group_messaging/`)
- در `internal/application/port/group_messaging_client.go`:
  - متد استریمینگ را با callback روی `GroupMessagingClient` اضافه کن تا لایهٔ `application` هیچ وابستگی به `google.golang.org/grpc` یا `pb` نداشته باشد:
    ```go
    SyncGroups(
        ctx context.Context,
        req groupmessaging.SyncRequest,
        onBatch func(groupmessaging.SyncBatch) error,
        onStatus func(groupmessaging.SyncGroupStatus) error,
    ) error
    ```
- در `internal/infrastructure/grpc/client/group_messaging/client.go`:
  - پیاده‌سازی `SyncGroups`:
    - اعتبارسنجی پیش‌شرط‌های پایه (`UserID`, `DeviceID`, `len(Groups) > 0`).
    - **مهم:** از `c.withTimeout(ctx)` (که ۱۰ ثانیهٔ unary می‌گذارد) استفاده **نکن**؛ `ctx` ورودی از UseCase/Handler deadline اختصاصی `sync_stream_timeout` (۶۰ ثانیه) را دارد و باید دقیقاً همان رعایت شود.
    - باز کردن یک استریم: `stream, err := c.stub.SyncGroups(ctx, pbReq)`.
    - حلقهٔ `stream.Recv()`:
      - روی `io.EOF` → خروج با `nil`.
      - روی خطا → مپ با `mapRPCError(err)` (و حفظ `context.Canceled` / `context.DeadlineExceeded`).
      - روی `Batch` → تبدیل به `groupmessaging.SyncBatch` و فراخوانی فوری `onBatch` (در صورت خطا، خروج فوری).
      - روی `GroupStatus` → تبدیل به `groupmessaging.SyncGroupStatus` و فراخوانی `onStatus` (در صورت خطا، خروج فوری).

---

### ۳. لایهٔ UseCase (`internal/application/usecase/syncgroups/`)
پکیج جدید `internal/application/usecase/syncgroups/usecase.go`:
- `Command`: `UserID`, `DeviceID`, `RequestID`, `Groups []groupmessaging.SyncGroupCursor`
- `Emitter` (یا callbackها):
  - `EmitBatch(ctx context.Context, data groupmessaging.SyncBatchData) (bool, error)` — مقدار `bool` نشان می‌دهد سوکت هنوز متصل بوده یا نه (`found`).
  - `EmitDone(ctx context.Context, data groupmessaging.SyncDoneData) error`
  - `EmitError(ctx context.Context, data groupmessaging.SyncErrorData) error`
- جریان `Execute(ctx context.Context, cmd Command, emit Emitter) error`:
  - slice محلی `statuses := make([]groupmessaging.SyncGroupStatus, 0, len(cmd.Groups))` برای تجمیع وضعیت نهایی گروه‌ها.
  - در `onBatch`:
    - اگر `ctx.Err() != nil` → برگرداندن `ctx.Err()`.
    - ارسال فوری `group:sync:batch` بدون بافرینگ.
    - اگر سوکت قطع شده بود (`!found`) → برگرداندن `context.Canceled` تا استریم gRPC فوراً متوقف شود.
  - در `onStatus`:
    - صرفاً append به `statuses` (تجمیع وضعیت گروه‌ها برای `group:sync:done`).
  - پس از اتمام `s.gms.SyncGroups`:
    - اگر `err == nil`: در صورت متصل بودن (`ctx.Err() == nil`) ارسال `group:sync:done` با `{ requestId, groups: statuses }`.
    - اگر `err != nil`:
      - اگر `errors.Is(err, context.Canceled)` (ناشی از Disconnect) → **هیچ `group:sync:error` یا `group:sync:done` ارسال نکن** و تمیز خارج شو.
      - در خطای سطح درخواست (Timeout → `TIMEOUT`، InvalidArgument → `BAD_REQUEST`، سایر خطاها → `INTERNAL_ERROR`): فقط `group:sync:error` با `{ requestId, code }` ارسال کن و **`group:sync:done` ارسال نکن**.

---

### ۴. لایهٔ Socket.IO Handler (`internal/interfaces/socketio/handler/groupchat/syncgroups/`)
پکیج جدید `internal/interfaces/socketio/handler/groupchat/syncgroups/handler.go`:
- پیاده‌سازی `socketiohandler.Registrar` (`Event() = event.GroupSync`, `Bind(s *socket.Socket)`).
- **مدیریت Context، Disconnect و Concurrency در سطح هر Socket (`Bind(s)`):**
  - یک `connCtx, connCancel := context.WithCancel(context.Background())` مخصوص همان سوکت بساز و روی هر دو رویداد `disconnecting` و `disconnect` (به‌صورت idempotent با `sync.Once` یا mutex) `connCancel()` و لغو تمام استریم‌های فعال همان سوکت را اجرا کن.
  - یک state ایمن در برابر race (`sync.Mutex` + `active map[string]context.CancelFunc` یا شمارنده + set از cancelFuncها + فلگ `closed bool`) برای **همان سوکت** نگه دار:
    - سقف هم‌زمانی = `maxConcurrentSyncsPerSocket` (از config، پیش‌فرض ۵؛ مستقل برای هر سوکت، بدون محدودیت تک‌درخواستی روی User/Device).
    - درخواست جدید **هیچ‌یک از Syncهای قبلی را لغو نکند**.
    - اگر تعداد Syncهای فعال `>= maxConcurrentSyncsPerSocket` بود → بلافاصله `group:sync:error` با `{ requestId, code: "TOO_MANY_CONCURRENT_SYNCS" }` ارسال کن و خارج شو.
    - هر Sync یک `streamCtx, streamCancel := context.WithTimeout(connCtx, syncStreamTimeout)` مستقل از `connCtx` می‌گیرد (لغو شدن یک Sync روی بقیه اثر نگذارد؛ Disconnect سوکت همه را لغو کند).
- **اجرای غیرمسدودکننده روی Goroutine + Panic Guard:**
  - داخل listener روی `lanes.Group` فقط چک سشن (`UserID`/`DeviceID`)، decode، `payload.Validate(maxSyncGroups)` و رزرو ظرفیت انجام شود؛ سپس اجرای استریم در یک goroutine مدیریت‌شده شروع شود و listener بلافاصله برگردد تا `lanes.Group` و `event_timeout: 20s` هرگز بلوکه نشوند.
  - داخل goroutine با `defer`:
    - `recover()` برای Panic Guard (لاگ خطا + در صورت متصل بودن سوکت ارسال `group:sync:error` با `INTERNAL_ERROR`).
    - آزادسازی قطعی ظرفیت رزروشده از Registry سوکت + `streamCancel()` در **تمام** مسیرهای خروج (موفقیت، خطا، timeout، cancel، panic).
  - قبل از هر ارسال روی سوکت، `connCtx.Err() != nil || !s.Connected()` چک شود تا پس از Disconnect هیچ Eventی ارسال نشود؛ همچنین برای تشخیص قطع سوکت در حین ارسال، وضعیت `found` را بررسی کن (اگر `EmitLocal` در `dispatcher.Facade` مقدار `found` را برنمی‌گرداند، از روش امن موجود در لایهٔ dispatcher/socket استفاده کن بدون شکستن بقیهٔ callerها).
  - در اعتبارسنجی ناموفق:
    - اگر payload اصلاً قابل decode نبود یا `requestId` معتبر نداشت → `h.errors.EmitBadRequest(ctx, socketID)`.
    - اگر `requestId` UUIDv7 معتبر بود ولی بقیهٔ فیلدها نامعتبر بود → می‌توان `group:sync:error` با `{ requestId, code: "BAD_REQUEST" }` فرستاد (تا کلاینت بداند کدام `requestId` رد شده).

---

### ۵. Wiring، Rate Limit مستقل، Lane و Wire
- در `cmd/gateway/providers.go`:
  - providerهای `MaxSyncGroups`، `SyncStreamTimeout`، `MaxConcurrentSyncsPerSocket` از `GroupMessagingConfig`.
  - افزودن `syncgroupshandler.Handler` به `provideRegistrars(...)`.
  - افزودن قانون مستقل در `provideRateLimitRegistry(...)` برای `event.GroupSync` با استفاده از باکت جدید `cfg.GroupSyncCapacity` و `cfg.GroupSyncRefillPerSec` (cost = `1`؛ کاملاً مستقل از باکت سایر eventهای گروه و مستقل از محدودیت concurrency).
  - نگاشت `event.GroupSync` در `socketLaneTable()` به `lanes.Group` (چون handler فوری goroutine می‌سازد و برمی‌گردد، `lanes.Group` را بلوکه نمی‌کند).
- در `cmd/gateway/wire.go` و `cmd/gateway/wire_gen.go`:
  - سیم‌کشی usecase و handler و providerهای جدید؛ ابتدا اجرای `wire` را بررسی کن و در صورت عدم امکان، مطابق الگوی فعلی پروژه `wire_gen.go` را به‌روز کن.
- در `cmd/gateway/ratelimit_registry_test.go`:
  - افزودن `&syncgroupshandler.Handler{}` به `productionRegistrars()` تا تست‌های پوشش RateLimit و Lane پاس شوند.

---

## بررسی و تحویل فاز ۳

در پایان فاز ۳:
1. دستورات زیر را اجرا کن و مطمئن شو همه بدون خطا پاس می‌شوند:
   - `go test -race ./...`
   - `go build ./...`
2. فهرست دقیق فایل‌های اضافه‌شده/تغییرکرده و خلاصهٔ طراحی concurrency و error handling را گزارش بده و **متوقف شو** تا پس از بررسی و تأیید سراغ فاز ۴ (تست‌های واحد جامع `-race` و مستندات) برویم.
