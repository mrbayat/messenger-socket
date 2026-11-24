# فاز ۱ (`new-apigateway-socket`) — قرارداد Proto، زیرساخت gRPC Streaming، Stream Interceptor و Config

## هدف فاز ۱

آماده‌سازی کامل زیرساخت Proto، gRPC Server Streaming (از جمله تزریق `x-api-key` روی استریم‌ها)، و پیکربندی‌های قابل‌تنظیم برای قابلیت `group:sync` در `new-apigateway-socket`، به‌طوری که در پایان این فاز کل پروژه بدون خطا کامپایل شود و تمام تست‌ها با `-race` سبز بمانند.

**محدودیت‌های اکید این فاز:**
- در این فاز **هیچ‌یک از RPCها یا Eventهای قدیمی** (`MarkGroupRead`، `GetGroupUnread`، `ListGroupMessages`، `group:unread:get`، `group:messages:list`، `max_unread_groups`، `max_list_page`) را **حذف نکن** (حذف یکجا و تمیز آن‌ها در فاز ۲ انجام می‌شود تا این فاز سبز بماند).
- در این فاز Handler و UseCase مربوط به `group:sync` را پیاده‌سازی نکن (فاز ۳).
- به سرویس `group-messaging-service` دست نزن.
- قبل از تغییر هر فایل، ساختار و الگوهای واقعی همان پکیج را بررسی کن.

---

## وظایف فاز ۱

### ۱. افزودن `SyncGroups` به Proto و بازتولید Stubها
- در `proto/group_messaging/v1/group_messaging.proto`، دقیقاً مطابق قرارداد نهایی `group-messaging-service`، RPC استریمینگ زیر و پیام‌های آن را اضافه کن (RPCهای قدیمی فعلاً تا فاز ۲ باقی بمانند):

```protobuf
rpc SyncGroups(SyncGroupsRequest) returns (stream SyncGroupsResponse);

message GroupSyncCursor {
  string group_id        = 1; // UUID
  string last_message_id = 2; // TIMEUUID; empty = start from allowed floor
}

message SyncGroupsRequest {
  string user_id   = 1; // from gateway session
  string device_id = 2; // required; ActiveDevice
  repeated GroupSyncCursor groups = 3; // 1..max_sync_groups
}

message SyncGroupsResponse {
  oneof payload {
    GroupSyncBatch  batch        = 1; // up to sync_batch_size records from one group
    GroupSyncStatus group_status = 2; // terminal status or group-level error
  }
}

message GroupSyncBatch {
  string group_id    = 1;
  repeated GroupMessageRecord items = 2;
  string next_cursor = 3; // last raw message_id scanned through this batch
}

message GroupSyncStatus {
  string group_id        = 1;
  string status          = 2; // OK | NOT_GROUP_DEVICE | INTERNAL_ERROR
  bool   has_more        = 3; // true if more than max_sync_group_records remain
  string next_cursor     = 4; // last raw message_id scanned for continuation
  bool   resync_required = 5; // true if input last_message_id was older than floor / retention
}
```

- دستور `make proto` را اجرا کن تا فایل‌های زیر بازتولید شوند:
  - `internal/infrastructure/grpc/gen/group_messaging/v1/group_messaging.pb.go`
  - `internal/infrastructure/grpc/gen/group_messaging/v1/group_messaging_grpc.pb.go`

---

### ۲. زیرساخت gRPC Client Streaming Interceptor و Connection Manager
- در `internal/infrastructure/grpc/interceptor/metadata.go`:
  - `StreamMetadata(fixed []string, extras PairsFunc) grpc.StreamClientInterceptor` و `StreamAPIKey(key string) grpc.StreamClientInterceptor` را مطابق الگوی `Metadata` و `APIKey` اضافه کن تا هدر `x-api-key` به‌صورت خودکار روی تمام RPCهای استریمینگ ارسال شود (و کلید خالی passthrough باشد و هرگز لاگ نشود).
- در `internal/infrastructure/grpc/interceptor/` تست واحد برای `StreamMetadata` و `StreamAPIKey` اضافه کن (کلید معتبر، کلید خالی، extras و ارسال صحیح metadata روی outgoing context).
- در `internal/infrastructure/grpc/manager/connection_manager.go` (`dial`):
  - `grpc.WithChainStreamInterceptor(streamAPIKeyIC)` را به `opts` اضافه کن (و اگر breaker استریم در این پکیج منطقی است، از همان الگوی موجود پیروی کن؛ توجه داشته باش که روی Stream نباید auto-retry میانهٔ استریم اضافه شود).
- در `internal/infrastructure/grpc/method/idempotency.go` (و تست مرتبط `idempotency_test.go`):
  - نام متد کامل `/groupmessaging.v1.GroupMessaging/SyncGroups` را مطابق قرارداد رجیستری متدهای موجود ثبت کن تا تست‌های پوشش رجیستری پاس شوند.

---

### ۳. پیکربندی‌های قابل‌تنظیم `group:sync` و باکت مستقل Rate Limit
- در `internal/config/` (`config.go`، `validate.go`، `runtime.go` و تست‌های مرتبط) و `internal/infrastructure/config/group_messaging_config.go`:
  - زیر `group_messaging` سه فیلد قابل‌پیکربندی زیر را (کنار فیلدهای فعلی) اضافه کن و اعتبارسنجی `> 0` را اعمال کن:
    - `max_sync_groups` (پیش‌فرض `5`)
    - `sync_stream_timeout` (پیش‌فرض `60s` — مستقل از `grpc.group_messaging.timeout: 10s`)
    - `max_concurrent_syncs_per_socket` (پیش‌فرض `5`)
  - زیر `ratelimit` یک باکت مستقل برای Sync اضافه کن (مثلاً `group_sync_capacity` و `group_sync_refill_per_sec` به همان الگوی `read_capacity`/`room_capacity` و `domain/ratelimit`):
    - مقادیر پیش‌فرض طوری باشند که ۳ تا ۵ درخواست اولیه هنگام اتصال مجدد کلاینت بدون مشکل عبور کنند ولی ارسال مکرر/Flood کنترل شود (مثلاً `group_sync_capacity: 6` و `group_sync_refill_per_sec: 1` یا متناسب با الگوی دقیق `internal/domain/ratelimit` و `internal/infrastructure/ratelimit`).
    - اعتبارسنجی مقادیر جدید را در `validate.go` اضافه کن.
- در هر سه فایل پیکربندی زیر مقادیر جدید را اضافه کن:
  - `config/config.local.yaml`
  - `config/config.develop.yaml`
  - `config/config.qa.yaml`
- تست‌های واحد config را به‌روز کن تا تمام مقادیر جدید و حالت‌های نامعتبر آن‌ها پوشش داده شوند.

---

## بررسی و تحویل فاز ۱

در پایان فاز ۱:
1. دستورات زیر را اجرا کن و مطمئن شو همه بدون خطا پاس می‌شوند:
   - `go test -race ./...`
   - `go build ./...`
2. فهرست دقیق فایل‌های تغییرکرده/اضافه‌شده، مقادیر Config و خروجی تست‌ها را گزارش بده و **متوقف شو** تا پس از بررسی و تأیید سراغ فاز ۲ (حذف RPCها و Eventهای قدیمی) برویم.
