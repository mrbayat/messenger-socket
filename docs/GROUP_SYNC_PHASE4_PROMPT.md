# فاز ۴ (`new-apigateway-socket`) — اصلاح جزئی Cancel سرور، تست‌های جامع `-race` و مستندات `group:sync`

## هدف فاز ۴

اطمینان از پایداری تولیدی `group:sync` در برابر race condition، disconnect، timeout، panic و خطاهای میانهٔ استریم، همراه با اصلاح یک مورد ظریف در `mapStreamError` و به‌روزرسانی مستندات معماری `docs/ARCHITECTURE.md`.

**محدودیت‌های این فاز:**
- قرارداد Eventها (`group:sync`، `group:sync:batch`، `group:sync:done`، `group:sync:error`) و Proto تغییر نکند.
- به سرویس `group-messaging-service` دست نزن.
- فایل‌های پرامپت فازها (`docs/GROUP_SYNC_PHASE*_PROMPT.md`) فعلاً دست‌نخورده بمانند (در صورت نیاز قبل از commit حذف می‌شوند).

---

## وظایف فاز ۴

### ۱. اصلاح جزئی `mapStreamError` در gRPC Client
- در `internal/infrastructure/grpc/client/group_messaging/client.go`:
  - در `mapStreamError(ctx, err)`: فقط زمانی `context.Canceled` برگردان که **`errors.Is(ctx.Err(), context.Canceled)`** برقرار باشد (یعنی واقعاً کلاینت/سوکت در Gateway cancel شده است).
  - اگر `ctx.Err() == nil` باشد ولی سرور GMS استریم را با `codes.Canceled` ببندد (مثلاً هنگام restart یا shutdown سرور)، نباید مثل disconnect خاموش بلعیده شود — باید از طریق `mapRPCError(err)` مپ شود تا کلاینت `group:sync:error` با `INTERNAL_ERROR` دریافت کند و منتظر نماند.

---

### ۲. تست‌های واحد و هم‌زمانی (`-race`) در تمام لایه‌ها
پوشش تست‌های پکیج‌های زیر را کامل بررسی و تکمیل کن:

1. **`internal/domain/groupmessaging/sync_test.go`:**
   - اعتبارسنجی `SyncPayload.Validate(maxGroups)`:
     - `requestId` خالی یا غیر UUIDv7 → رد
     - `groups` خالی یا بیش از `maxGroups` → رد
     - dedup گروه‌های تکراری با حفظ ترتیب first-seen
     - `groupId` نامعتبر → رد؛ `lastMessageId` خالی (مجاز)، TIMEUUID معتبر (مجاز)، نامعتبر (رد)
   - مپرهای `ToSyncBatchData` و `ToSyncDoneData`:
     - آرایه‌های خالی `[]` باشند نه `null`
     - `ciphertext` به‌صورت standard base64 (و روی delete رشتهٔ خالی)
     - حفظ دقیق `nextCursor`، `hasMore` و `resyncRequired` بدون تغییر.

2. **`internal/infrastructure/grpc/client/group_messaging/` (`client_sync_test.go`):**
   - تست استریم واقعی (با fake `pb.GroupMessagingClient` / `grpc.ClientStream` یا bufconn):
     - دریافت چند `GroupSyncBatch` و `GroupSyncStatus` تا `io.EOF` بدون بافرینگ و به ترتیب دریافت.
     - عدم اعمال timeout ده‌ثانیه‌ای unary وقتی `ctx` deadline اختصاصی دارد.
     - `ctx.Canceled` سمت کلاینت → `context.Canceled`.
     - `codes.Canceled` از سمت سرور وقتی `ctx.Err() == nil` → مپ به خطای غیر از `context.Canceled` (مثلاً `ErrGRPCInternal`).
     - `codes.DeadlineExceeded` → `port.ErrGRPCTimeout`؛ `codes.InvalidArgument` → `port.ErrGRPCInvalidArgument`.
     - توقف فوری حلقه در صورت خطای `onBatch`.

3. **`internal/application/usecase/syncgroups/` (`usecase_test.go`):**
   - ارسال فوری هر `batch` با حفظ `requestId` و `nextCursor` دقیقاً از GMS.
   - تجمیع وضعیت‌های متعدد گروه‌ها (شامل `OK` و `NOT_GROUP_DEVICE` و `INTERNAL_ERROR` سطح گروه) در یک `group:sync:done`.
   - قطع سوکت وسط استریم (`EmitBatch` برگرداند `found=false`) → بازگشت `context.Canceled` به GMS و عدم ارسال `done` یا `error`.
   - خطای سطح درخواست (`ErrGRPCTimeout` → `TIMEOUT`، `ErrGRPCInvalidArgument` → `BAD_REQUEST`، سایر خطاها → `INTERNAL_ERROR`) → ارسال `group:sync:error` و **عدم ارسال** `group:sync:done`.
   - `context.Canceled` (disconnect) → نه `done` و نه `error`.

4. **`internal/interfaces/socketio/handler/groupchat/syncgroups/` (`handler_test.go`):**
   - **هم‌زمانی ۵ استریم هم‌زمان روی یک سوکت:**
     - باز شدن هم‌زمان ۵ استریم با ۵ `requestId` متفاوت بدون اینکه هیچ‌کدام قبلی را لغو کند.
     - درخواست ششم → رد فوری با `group:sync:error` (`code: "TOO_MANY_CONCURRENT_SYNCS"`) و عدم اثر روی ۵ استریم فعال.
     - پس از پایان یکی از ۵ استریم، آزاد شدن ظرفیت و پذیرش درخواست جدید.
     - مستقل بودن ظرفیت بین دو سوکت مجزا (حتی برای یک کاربر/دستگاه واحد).
   - **Disconnect و Cancellation:**
     - با `state.close()` (شبیه‌سازی `disconnecting`/`disconnect`) هر ۵ استریم فعال فوراً cancel شوند و هیچ Eventی پس از disconnect ارسال نشود.
     - لغو شدن یا خطای یک استریم روی سایر استریم‌های فعال همان سوکت اثر نگذارد.
   - **Panic Guard:**
     - panic داخل `uc.Execute` ریکاور شود، ظرفیت رزروشده و `streamCancel` حتماً آزاد شوند (`activeCount() == 0`) و `group:sync:error` (`INTERNAL_ERROR`) ارسال شود (در صورت متصل بودن سوکت).
   - **غیرمسدودکننده بودن Handler:**
     - `handle` بلافاصله برگردد در حالی که `uc.Execute` هنوز در goroutine مشغول است (تأیید عدم بلوکه شدن `lanes.Group` و `event_timeout: 20s`).
   - **اعتبارسنجی ورودی:**
     - payload نامعتبر بدون `requestId` معتبر → `BAD_REQUEST` استاندارد.
     - `requestId` UUIDv7 معتبر با `groups` نامعتبر → `group:sync:error` با `{ requestId, code: "BAD_REQUEST" }`.

---

### ۳. به‌روزرسانی مستندات (`docs/ARCHITECTURE.md`)
- در `docs/ARCHITECTURE.md` (و هر سند دیگر در `docs/` به‌جز فایل‌های پرامپت):
  - حذف تمام ارجاعات منسوخ به `MarkGroupRead`، `group:unread:get` (`GetGroupUnread`)، `group:messages:list` (`ListGroupMessages`)، `max_unread_groups` و `max_list_page`.
  - مستندسازی کامل جریان `group:sync` شامل:
    - قرارداد WebSocket (`group:sync` → `group:sync:batch`، `group:sync:done`، `group:sync:error` با `requestId` UUIDv7)
    - ارتباط gRPC Server Streaming با GMS و `StreamAPIKey` (`WithChainStreamInterceptor`)
    - مدیریت هم‌زمانی per-socket (`max_concurrent_syncs_per_socket: 5` و `TOO_MANY_CONCURRENT_SYNCS`)
    - مدیریت Disconnect/Context، Goroutine + Panic Guard، `sync_stream_timeout: 60s` و باکت مستقل Rate Limit (`group_sync_capacity` / `group_sync_refill_per_sec`).

---

## بررسی و تحویل فاز ۴

در پایان فاز ۴:
1. دستورات زیر را اجرا کن و مطمئن شو همه بدون خطا و بدون race پاس می‌شوند:
   - `go test -race -count=1 ./...`
   - `go build ./...`
2. گزارش نهایی بده شامل:
   - تأیید اصلاح `mapStreamError`
   - فهرست فایل‌های تست و مستندات تغییرکرده/اضافه‌شده
   - نتیجهٔ `go test -race -count=1 ./...` و `go build ./...`.
