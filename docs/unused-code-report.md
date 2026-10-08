# گزارش کدهای استفاده‌نشده (Unused Code Report)

> تاریخ بررسی: 2026-09-30
> وضعیت: **اجرا شد.** گروه‌های A، B، D و موارد C4/C5 حذف شدند. `go build ./...`، `go vet ./...`، `go vet -tags wireinject ./cmd/gateway/` و `go test ./...` همه سبز؛ `go.mod`/`go.sum` بدون تغییر.

## نتیجه‌ی نهایی

**نگه داشته شد (با دلیل):**

- **C1–C3** (`provideNilSocketIOAdapter`، `provideRoutingHeartbeat`، `provideRoutingDeregister`): در بررسی دقیق‌تر معلوم شد مرده نیستند — `socketio.NewServer` به `socket.AdapterConstructor`، heartbeat use case به `HeartbeatManager` و `disconnect.NewService` به `SessionDeregistrar` نیاز دارند و graph در `wire.go` این وابستگی‌ها را فقط از همین providerها تأمین می‌کند (`wire_gen.go` مقدارشان را inline کرده). حذفشان `wire generate` آینده را می‌شکند.
- **D5** (`keys.BootstrapAllow`): gate امنیتی `devicebootstrap.StartBootstrap` دوباره فعال شد و از آن استفاده می‌کند (کلید را user-auth-service در تکمیل QR می‌نویسد).
- **D21، D22 و گروه E**: طبق توضیح جدول‌ها.
- `response.StatusInfo`/`StatusWarning`: پس از حذف builderها فقط در تست ماندند، ولی بخشی از enum مستند wire (`docs/call-events.md`) هستند.

**حذف‌های زنجیره‌ای (پس از اسکن مجدد):**

- `deviceevent`: `EventTypeMessageNew/Edit/Delete`، `EventTypeChatCreated/Updated/Deleted`، `MessageNew/Edit/DeletePayload`، `ChatCreated/Updated/DeletedPayload`، `ChatType` — فقط پکیج‌های نمونه‌ی B از آن‌ها استفاده می‌کردند.
- `devicesequence.Service.GetNextSeq` — فقط `DispatchToDevice` (A11) از آن استفاده می‌کرد.
- `routing.Epoch.GreaterOrEqual/Equal/LessOrEqual` — فقط `fence.go` (D2) از آن‌ها استفاده می‌کرد.
- `directmessage.AckType` + ثابت‌هایش — فقط `MessageAckHash` (D4) از آن استفاده می‌کرد.
- `DefaultRoutingConfig` (D7) به‌جای حذف، به `routing_defaults_test.go` منتقل شد (fixture تست).

## روش بررسی

| ابزار | کاربرد |
| --- | --- |
| `deadcode ./cmd/...` | توابعی که از `main` باینری‌ها (`cmd/gateway`, `cmd/configcheck`) قابل دسترسی نیستند |
| `deadcode -test ./...` | همان، با در نظر گرفتن تست‌ها |
| `staticcheck -checks U1000` | شناسه‌های unexported استفاده‌نشده |
| اسکنر اختصاصی (`go/packages` + `go/types`) | شمارش ارجاع به همه‌ی شناسه‌های package-level (type/const/var/func/method) در کد production، تست‌ها و `wire.go` (build tag `wireinject`) |
| `go list -deps ./cmd/...` | پکیج‌هایی که اصلاً در باینری لینک نمی‌شوند |

همه‌ی موارد زیر با `rg` دستی هم تأیید شده‌اند.

**مستثنا شده‌ها:** کد generated پروتوباف (`internal/infrastructure/grpc/gen/**`، حدود ۲۹۰ مورد مثل `RegisterXxxServiceServer`، `UnsafeXxxServiceServer`، `GroupMemberRole_*`) — دستی ویرایش نمی‌شوند و با `buf generate` بازتولید می‌شوند.

---

## گروه A — کاملاً استفاده‌نشده (نه production، نه تست، نه wire) — پیشنهاد: حذف

| # | شناسه | مکان | توضیح |
| --- | --- | --- | --- |
| A1 | `rateLimitExemptInboundEvents` | `cmd/gateway/providers.go:326` | map خالی؛ کامنتش به `ratelimit_coverage_test.go` اشاره دارد که **وجود ندارد** |
| A2 | `newStoreWithScripter` | `internal/infrastructure/ratelimit/redis_store.go:81` | «test seam» که هیچ تستی از آن استفاده نمی‌کند |
| A3 | `Identity`، `Authenticator` (کل فایل) | `internal/application/port/authenticator_port.go` | پورت قدیمی؛ هیچ پیاده‌سازی/مصرف‌کننده‌ای ندارد |
| A4 | `ErrUnauthorized` (کل فایل) | `internal/application/port/errors.go` | فقط در کامنت `Authenticator` ذکر شده |
| A5 | `Database` (کل فایل) | `internal/application/port/database_port.go` | پورت بدون پیاده‌سازی/مصرف |
| A6 | `RoutingTarget` | `internal/domain/routing/routing_table.go:11` | type استفاده‌نشده |
| A7 | `event.EditDirectMessageSync` | `internal/domain/event/events.go:161` | تکراری؛ `editdirectmessagesendersync/wire.go` ثابت خودش `WireEventEditDirectMessageSync` را با همان مقدار تعریف کرده |
| A8 | `ciphertext.MinLen` | `internal/domain/ciphertext/ciphertext.go:10` | فقط `MaxLen` استفاده می‌شود |
| A9 | `OTELCfg` | `internal/infrastructure/config/config.go:81` | accessor استفاده‌نشده |
| A10 | `ParseSamplerArg` | `internal/infrastructure/config/otel_config.go:98` | helper استفاده‌نشده |
| A11 | `eventdispatcher.Service.DispatchToDevice` | `internal/application/service/eventdispatcher/dispatcher.go:199` | همه‌ی call-siteها از `DispatchToDevices` استفاده می‌کنند؛ این متد (تک‌device) هیچ فراخوانی ندارد |
| A12 | `call.CallPermission.IsAllowed` | `internal/domain/call/permission.go:25` | handler از `switch` استفاده می‌کند |
| A13 | `redis.Client.Inner` | `internal/infrastructure/cache/redis/client.go:580` | |
| A14 | `kafka.Producer.Inner` | `internal/infrastructure/messaging/kafka/producer.go:103` | |
| A15 | `kafka.Consumer.Group` | `internal/infrastructure/messaging/kafka/consumer.go:80` | |
| A16 | `ConnectionManager.Register`، `ConnectionManager.Warm` | `internal/infrastructure/grpc/manager/connection_manager.go:80,128` | |
| A17 | `socketio.Server.Mux` | `internal/infrastructure/socketio/server.go:92` | |
| A18 | `InMemoryLeaseCache.Len` | `internal/infrastructure/ratelimit/lease_cache.go:205` | |
| A19 | `AtomicMetrics.Snapshot`، `Snapshot.L1HitRatio` (+ type `Snapshot` اگر مصرف دیگری نداشت) | `internal/infrastructure/ratelimit/metrics_atomic.go:74-110` | کامنت می‌گوید «برای تست‌ها» ولی هیچ تستی ندارد |
| A20 | `Atomic.Snapshot`، `Snapshot.CacheHitRatio` (+ type `Snapshot` اگر مصرف دیگری نداشت) | `internal/infrastructure/routing/metrics/atomic.go:91-120` | exporter‌ای وجود ندارد |
| A21 | `adminonlinedevice.NewService` | `internal/application/service/adminonlinedevice/service.go:82` | production از `NewServiceWithTTL` استفاده می‌کند |
| A22 | `devicebootstrap.NewService` | `internal/application/service/devicebootstrap/service.go:294` | production از `NewServiceWithTTL` استفاده می‌کند |
| A23 | `DirectMessageDeliveredConfirmPayload` + `EventTypeDirectMessageDeliveredConfirm` | `internal/domain/deviceevent/types.go:174,534` | هیچ dispatcher/wire mapping ندارد (پس هرگز persist نشده؛ حذف برای replay امن است). ثابت فقط در `types_test.go` |
| A24 | `DirectMessageSeenPayload` + `EventTypeDirectMessageSeen` | `internal/domain/deviceevent/types.go:198,558` | همان وضعیت A23 |

---

## گروه B — کد «مرده» که در DI ساخته می‌شود ولی هیچ‌کس صدا نمی‌زند — پیشنهاد: حذف

| # | شناسه | مکان | توضیح |
| --- | --- | --- | --- |
| B1 | پکیج `devicemessage` (کل پکیج) | `internal/application/service/devicemessage/` | طبق کامنت خودش «EXAMPLE integration» فاز ۱ است. `SendMessage/EditMessage/DeleteMessage` هیچ فراخوانی ندارند؛ فقط در `App.DeviceMessage` نگه داشته می‌شود |
| B2 | پکیج `devicechat` (کل پکیج) | `internal/application/service/devicechat/` | همان؛ `CreateChat/UpdateChat/DeleteChat` بدون فراخوانی؛ فقط `App.DeviceChat` |

حذف B نیازمند ویرایش این‌هاست: فیلدهای `DeviceMessage`/`DeviceChat` در `cmd/gateway/app.go`، دو خط `NewService` در `cmd/gateway/wire.go`، و ساخت/مقداردهی آن‌ها در `cmd/gateway/wire_gen.go`.

---

## گروه C — فقط در `wire.go` (build tag `wireinject`) ارجاع دارند؛ `wire_gen.go` (که واقعاً build می‌شود) از آن‌ها استفاده نمی‌کند — پیشنهاد: حذف از هر دو جا

| # | شناسه | مکان |
| --- | --- | --- |
| C1 | `provideNilSocketIOAdapter` | `cmd/gateway/providers.go:113` |
| C2 | `provideRoutingHeartbeat` | `cmd/gateway/providers.go:548` |
| C3 | `provideRoutingDeregister` | `cmd/gateway/providers.go:552` |
| C4 | `DeviceReplayCfg` | `internal/infrastructure/config/config.go:74` |
| C5 | `RoutingCfg` | `internal/infrastructure/config/config.go:80` |

> چون `wire_gen.go` دستی نگهداری می‌شود، `wire.go` عملاً مستند graph است. حذف این‌ها باید هم‌زمان از provider set در `wire.go` انجام شود تا `go vet -tags wireinject` هم سالم بماند.

---

## گروه D — فقط در تست‌ها استفاده می‌شوند (production استفاده نمی‌کند) — نیاز به تصمیم شما

حذف این‌ها یعنی حذف تست‌های مربوطه هم. برخی ممکن است عمداً برای آینده نگه داشته شده باشند.

| # | شناسه | مکان | نظر |
| --- | --- | --- | --- |
| D1 | پکیج `room` (کل پکیج: `DirectChat`، `UserPersonal`، `UserDevice`، `Call`) | `internal/domain/chat/room/` | در هیچ باینری لینک نمی‌شود (routing جدید جایگزین room شده). **پیشنهاد: حذف** |
| D2 | `ShouldRegister`، `ShouldDeregister`، `ShouldReap` (کل فایل) | `internal/domain/routing/fence.go` | منطق fencing در registry پیاده شده و این‌ها صدا زده نمی‌شوند. **پیشنهاد: حذف** |
| D3 | `response.Info`، `response.Warning`، `response.ErrorEmpty` | `internal/application/response/builder.go:32,37,48` | **پیشنهاد: حذف** |
| D4 | `keys.MessageAckHash` (+ `ackHashPrefix`) | `internal/application/cache/keys/message_ack_keys.go:15,53` | **پیشنهاد: حذف** |
| D5 | `keys.BootstrapAllow` | `internal/application/cache/keys/sync_keys.go:33` | در gate فعال `StartBootstrap` استفاده می‌شود. **نگه داشته شد** |
| D6 | `NormalizeOTLPEndpoint`، `EndpointIsHTTPS` | `internal/config/otel.go:10,24` | `ClearOTLPProcessEnv` همان فایل استفاده می‌شود و می‌ماند. **پیشنهاد: حذف** |
| D7 | `DefaultRoutingConfig` | `internal/infrastructure/config/routing_defaults.go:24` | فقط fixture تست. **پیشنهاد: حذف یا انتقال به فایل تست** |
| D8 | `splitCSV` | `internal/infrastructure/config/grpc_resilience_config.go:107` | **پیشنهاد: حذف** |
| D9 | `deviceevent.DeviceRoom` | `internal/domain/deviceevent/types.go:641` | **پیشنهاد: حذف** |
| D10 | `deviceevent.SocketEventName` | `internal/domain/deviceevent/types.go:61` | **پیشنهاد: حذف** |
| D11 | `deviceevent.ChatTypeDirect`، `ChatTypeGroup` | `internal/domain/deviceevent/types.go:302-303` | اگر type `ChatType` هم مصرف دیگری نداشت، آن هم. **پیشنهاد: حذف** |
| D12 | `call.MaxCallStartCiphertextLen` | `internal/domain/call/signaling.go:96` | **پیشنهاد: حذف** |
| D13 | `chat.ErrEmptyUserID`، `ErrEmptyChatID`، `ErrEmptyDeviceID`، `ErrChatTypeNotSupported` | `internal/domain/chat/errors.go` | بقیه‌ی خطاهای همان فایل استفاده می‌شوند. **پیشنهاد: حذف** |
| D14 | `presence.ErrEmptyChatID` | `internal/domain/presence/errors.go:19` | **پیشنهاد: حذف** |
| D15 | `callstate.NewService`، `presencesubscriber.NewService` | `service.go:43` / `service.go:80` | production از `NewServiceWithTTL` استفاده می‌کند؛ تست‌ها باید به `NewServiceWithTTL` منتقل شوند. **پیشنهاد: حذف + اصلاح تست‌ها** |
| D16 | `Visibility.IsKnown` | `internal/domain/account/visibility.go:29` | **پیشنهاد: حذف** |
| D17 | `CallDirection.IsValid` | `internal/domain/call/signaling.go:278` | **پیشنهاد: حذف** |
| D18 | `PresenceStatus.IsValid` | `internal/domain/presence/status.go:15` | **پیشنهاد: حذف** |
| D19 | `RoutingTable.IsEmpty` | `internal/domain/routing/routing_table.go:74` | **پیشنهاد: حذف** |
| D20 | `Session.WithHeartbeat` | `internal/domain/routing/session.go:56` | **پیشنهاد: حذف** |
| D21 | `resilience.AtomicMetrics.Snapshot` | `internal/infrastructure/grpc/resilience/metrics_atomic.go:64` | **پیشنهاد: نگه‌داشتن** (تست‌های resilience برای assert به آن وابسته‌اند) |
| D22 | `method.nonIdempotent` | `internal/infrastructure/grpc/method/idempotency.go:73` | **پیشنهاد: نگه‌داشتن** — عمداً برای coverage test است تا هر RPC جدید دستی طبقه‌بندی شود |

---

## گروه E — false positive / باید بماند

| شناسه | دلیل |
| --- | --- |
| `sessionHandler.Setup/Cleanup/ConsumeClaim` (`kafka/runner.go`) | پیاده‌سازی `sarama.ConsumerGroupHandler`؛ Sarama صدا می‌زند |
| `scramClient.Begin/Step/Done` (`kafka/sarama_config.go`) | پیاده‌سازی `sarama.SCRAMClient` |
| `exitErr.Unwrap` (`cmd/gateway/main.go:160`) | توسط `errors.Is/As` به‌صورت ضمنی صدا زده می‌شود |
| `socketsession.AuthInfraError` | عضو میانی enum با `iota`؛ حذفش مقادیر بعدی را جابه‌جا می‌کند. کم‌خطر است ولی سود ندارد — **پیشنهاد: نگه‌داشتن** |
| کد generated پروتوباف | با `buf generate` بازتولید می‌شود |

---

## نکات اجرای حذف

1. حذف هر گروه ممکن است کدهای جدیدی را «استفاده‌نشده» کند (مثلاً type `Snapshot` پس از حذف متد `Snapshot()`، یا `ChatType` پس از حذف ثابت‌هایش). پس از هر گروه اسکن دوباره اجرا می‌شود.
2. تغییری در wire contract سوکت یا payloadهای ذخیره‌شده ایجاد نمی‌شود — هیچ‌یک از موارد بالا روی wire یا replay اثر ندارد.
3. پس از حذف: `go build ./...`، `go vet ./...`، `go vet -tags wireinject ./cmd/gateway/`، `go test ./...` و بررسی عدم تغییر `go.mod`/`go.sum`.
