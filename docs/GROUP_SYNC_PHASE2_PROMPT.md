# فاز ۲ (`new-apigateway-socket`) — حذف کامل RPCها و Eventهای منسوخ (`MarkGroupRead`، `GetGroupUnread`، `ListGroupMessages`)

## هدف فاز ۲

هماهنگ‌سازی کامل `new-apigateway-socket` با حذف ۳ RPC منسوخ در `group-messaging-service` (`MarkGroupRead`، `GetGroupUnread`، `ListGroupMessages`) و پاک‌سازی کامل Handlerها، UseCaseها، Proto، gRPC Client، Config و تست‌های اختصاصی آن‌ها، بدون آسیب به کدهای مشترک و منطق Presence/Join/Leave.

**محدودیت‌های اکید این فاز:**
- در این فاز هنوز Handler و UseCase مربوط به `group:sync` را پیاده‌سازی نکن (فاز ۳).
- **فقط** فراخوانی `MarkGroupRead` از `group:chat:join` و `group:chat:leave` حذف شود؛ منطق membership، ack و Presence (subscribe/unsubscribe و `group:members:online`) در Join و Leave کاملاً دست‌نخورده بماند.
- کدهای مشترکِ در حال استفاده (مثل `GroupMessageRecord` در proto، `ReceiveData` / `group:receive:message`، `GroupNotFound`، `ListItem` اگر جای دیگری استفاده می‌شود — قبل از حذف هر تایپ، کل مصرف‌کنندگانش را چک کن) حذف نشوند.
- به سرویس `group-messaging-service` دست نزن.
- فایل `cmd/gateway/wire_gen.go` را مطابق روش پروژه به‌روزرسانی کن (ابتدا بررسی کن اگر `wire` قابل اجراست با generator تولید شود، وگرنه مطابق الگوی فعلی پروژه به‌روز کن).

---

## وظایف فاز ۲

### ۱. حذف ۳ RPC منسوخ از Proto و بازتولید Stubها
- در `proto/group_messaging/v1/group_messaging.proto`:
  - RPCهای زیر و پیام‌های Request/Response اختصاصی آن‌ها را حذف کن:
    - `MarkGroupRead` (`MarkGroupReadRequest`، `MarkGroupReadResponse`)
    - `GetGroupUnread` (`GetGroupUnreadRequest`، `GroupUnread`، `GetGroupUnreadResponse`)
    - `ListGroupMessages` (`ListGroupMessagesRequest`، `ListGroupMessagesResponse`)
  - **`GroupMessageRecord` را نگه دار** (توسط `GroupSyncBatch` استفاده می‌شود).
- دستور `make proto` را اجرا کن تا فایل‌های `internal/infrastructure/grpc/gen/group_messaging/v1/*.pb.go` بازتولید شوند.
- در `internal/infrastructure/grpc/method/idempotency.go` و `idempotency_test.go`:
  - ارجاعات `MarkGroupRead`، `GetGroupUnread` و `ListGroupMessages` را حذف کن (`SyncGroups` باقی بماند).

---

### ۲. حذف فراخوانی `MarkGroupRead` از `group:chat:join` و `group:chat:leave`
- در `internal/application/usecase/groupchatjoin/usecase.go` و `usecase_test.go`:
  - فراخوانی async `MarkGroupRead` را حذف کن (و اگر فیلد `gms` دیگر در این usecase مصرفی ندارد، از struct/constructor و تست‌ها پاک کن).
  - منطق عضویت، ack و presence (`SubscribeGroup` / `group:members:online`) کاملاً حفظ شود.
- در `internal/application/usecase/groupchatleave/usecase.go` و `usecase_test.go`:
  - فراخوانی async `MarkGroupRead` را حذف کن (و اگر فیلد `gms` دیگر مصرفی ندارد، پاک کن).
  - منطق عضویت و presence (`UnsubscribeGroup`) کاملاً حفظ شود.

---

### ۳. حذف کامل `group:unread:get` و `group:messages:list`
- پکیج‌های زیر را به‌طور کامل حذف کن:
  - `internal/interfaces/socketio/handler/groupchat/getgroupunread/`
  - `internal/application/usecase/getgroupunread/`
  - `internal/interfaces/socketio/handler/groupchat/listgroupmessages/`
  - `internal/application/usecase/listgroupmessages/`
- در `internal/domain/event/events.go`:
  - ثابت‌های `GetGroupUnread`، `GetGroupUnreadAck`، `ListGroupMessages`، `ListGroupMessagesAck` را حذف کن.
- در `internal/domain/groupmessaging/` (`types.go`، `wire.go` و تست‌ها):
  - تایپ‌ها و validator/mapperهای اختصاصی `MarkRead*`، `Unread*` و `ListPayload`/`ListRequest`/`ListResponse`/`ListAckData` را حذف کن.
  - **دقت:** هر تایپ مشترکی (مثلاً اگر `ListAckItem` یا `ListItem` توسط `group:receive:message` یا بخش دیگری استفاده می‌شود) را دست نزن یا فقط بخش بدون مصرف‌کننده را حذف کن.
- در `internal/application/port/group_messaging_client.go` و `internal/infrastructure/grpc/client/group_messaging/client.go` (و تست‌های آن):
  - متدهای `MarkGroupRead`، `GetGroupUnread` و `ListGroupMessages` را حذف کن.

---

### ۴. حذف Configهای اختصاصی منسوخ و به‌روزرسانی DI / Registries
- در `internal/config/` (`config.go`، `validate.go`، `runtime.go`، `config_test.go`)، `internal/infrastructure/config/group_messaging_config.go` و هر ۳ فایل `config/config.{local,develop,qa}.yaml`:
  - فیلدهای `max_unread_groups` (`MaxUnreadGroups`) و `max_list_page` (`MaxListPage`) و اعتبارسنجی آن‌ها را در صورت نبود هیچ مصرف‌کنندهٔ دیگری حذف کن.
- در `cmd/gateway/`:
  - `providers.go`: حذف providerهای `MaxUnreadGroups`، `MaxListPage`، حذف `getgroupunread` و `listgroupmessages` از `provideRegistrars`، `provideRateLimitRegistry` و `socketLaneTable`.
  - `wire.go` و `wire_gen.go`: حذف dependencyها و providerهای منسوخ (و به‌روزرسانی constructorهای `groupchatjoin`/`groupchatleave` در صورت حذف `gms`).
  - `ratelimit_registry_test.go` (و سایر تست‌های `cmd/gateway/`): حذف ارجاعات `getgroupunread` و `listgroupmessages`.

---

## بررسی و تحویل فاز ۲

در پایان فاز ۲:
1. مطمئن شو در `internal/`، `cmd/`، `proto/` و `config/` هیچ ارجاعی به `MarkGroupRead`، `GetGroupUnread`، `ListGroupMessages`، `group:unread:get`، `group:messages:list`، `max_unread_groups` و `max_list_page` باقی نمانده است.
2. دستورات زیر را اجرا کن و مطمئن شو همه بدون خطا پاس می‌شوند:
   - `go test -race ./...`
   - `go build ./...`
3. فهرست دقیق فایل‌های تغییرکرده/حذف‌شده و نتیجهٔ تست‌ها را گزارش بده و **متوقف شو** تا پس از بررسی و تأیید سراغ فاز ۳ (پیاده‌سازی کامل `group:sync`) برویم.
