# Directed Routing — راهنمای فایل‌ها

این سند فایل‌های لایه‌های `routing` را توضیح می‌دهد. پیام‌رسانی real-time بین نودهای gateway دیگر از طریق Redis Adapter / room broadcast Socket.IO نیست؛ بلکه از **Connection Registry** (Dragonfly) و **هدایت مستقیم به inbox همان نود مقصد** استفاده می‌کند.

**گارانتی تحویل:** best-effort، at-most-once، فقط به سوکت‌های آنلاین. هر عدم‌تحویل گزارش می‌شود (`MissReporter`) و silent drop مجاز نیست.

معماری Clean/Onion است — وابستگی فقط به سمت داخل:

```
domain/routing  ←  application/routing  ←  infrastructure/routing
```

جزئیات طراحی: [`directed-routing-design.md`](./directed-routing-design.md)  
وضعیت cutover: [`directed-routing-handoff-to-cursor.md`](./directed-routing-handoff-to-cursor.md)

---

## نمای کلی مسیر داده

```
Handler / Kafka
      │
      ▼
 Dispatcher (facade) ── EmitLocal ──► LocalSocketDispatcher (همین نود)
      │
      ▼ RouteToUser / RouteToDevice
 DeliverMessage (Router)
      │
      ├─ ConnectionResolver + cache محلی
      │         ▼
      │   ConnectionRegistry (Dragonfly Lua)
      │
      └─ RoutingPublisher ──► pub/sub inbox نود مقصد
                                    │
                                    ▼
                          DispatchInbound + Dedup
                                    │
                                    ▼
                          LocalSocketDispatcher → Socket.IO
```

Lifecycle اتصال جداگانه است: `Register` / `Deregister` / `Heartbeat.TouchSession`.

---

## ۱. `internal/domain/routing`

لایه دامنه — بدون وابستگی به Socket.IO، Dragonfly یا Kafka. فقط تایپ‌ها، قوانین fencing و invariantها.

| فایل | نقش |
|---|---|
| `ids.go` | تایپ‌های `UserID`، `DeviceID`، `SocketID`، `NodeID` و اعتبارسنجی (مثلاً بدون delimiter) |
| `epoch.go` | `Epoch` مونوتونیک برای fencing ثبت/حذف/reap |
| `session.go` | aggregate یک اتصال زنده: user + device + socket + node + epoch + heartbeat |
| `message.go` | `OutboundMessage`، recipientها (`user` یا `user+device`)، `DeliveryOutcome` |
| `routing_table.go` | جدول مسیر: پیام به کدام `(node, shard)` و کدام سوکت‌ها برود |
| `fence.go` | قوانین خالص compare-before-write / compare-and-delete / reap — مشخصات همان Luaها |
| `miss.go` | `DeliveryMiss` و دلایل عدم‌تحویل (`no_connection`، `socket_gone`، …) |
| `errors.go` | خطاهای دامنه (id نامعتبر، epoch صفر، …) |
| `routing_test.go` / `fence_race_test.go` | تست invariantها و raceهای fencing |

---

## ۲. `internal/application/routing`

لایه کاربرد — orchestration و interfaceها (port). هنوز بدون Dragonfly/Socket.IO واقعی.

### `port/`

| فایل | نقش |
|---|---|
| `ports.go` | قراردادها: `ConnectionRegistry`، `ConnectionResolver`، `MessageRouter`، `RoutingPublisher`، `NodeDispatcher`، `LocalSocketDispatcher`، `MissReporter`، `HeartbeatManager`، `NodeLeaseStore`، `EpochAllocator`، `NodeIdentity`، … |
| `metrics.go` | پورت متریک‌های routing |

### `usecase/`

| فایل | نقش |
|---|---|
| `register.go` | ثبت اتصال روی connect: epoch جدید + نوشتن registry + جدول محلی |
| `deregister.go` | خروج اتصال روی disconnect: مقایسه epoch و پاک‌کردن |
| `deliver.go` | **مسیر داغ:** resolve → publish به inbox نودهای مقصد؛ گزارش miss |
| `dispatch.go` | دریافت envelope از inbox همین نود: dedup → emit محلی → miss اگر socket رفته |
| `reap.go` | پاک‌کردن sessionهای نودهایی که leaseشان بعد از grace مرده |
| `usecase_test.go` | تست‌های use case با fake portها |

### `state/`

| فایل | نقش |
|---|---|
| `session_table.go` | جدول in-memory همین نود (`SocketID → Session`) — منبع حقیقت محلی برای re-assert و refresh TTL |

### `dispatcher/`

| فایل | نقش |
|---|---|
| `dispatcher.go` | **Facade قطعover برای handlerها:** یک وابستگی به‌جای Emitter قدیمی — `EmitLocal` / `RouteToUser(s)` / `RouteToDevice` |
| `dispatcher_test.go` | تست facade |

---

## ۳. `internal/infrastructure/routing`

آداپترهای واقعی. نقطهٔ ورود مونتاژ: `module`.

### `module/`

| فایل | نقش |
|---|---|
| `module.go` | مونتاژ کل subsystem؛ خروجی: `Router`، `Register`، `Deregister`، `Heartbeat`، `Start`/`Close` |

### `dragonfly/` — Connection Registry روی Dragonfly

| فایل | نقش |
|---|---|
| `registry.go` | پیاده‌سازی `ConnectionRegistry` (Register / Deregister / Lookup / Reap / RefreshTTL) |
| `scripts.go` | اسکریپت‌های Lua اتمیک (`register` / `deregister` / `reap` / prune) |
| `keys.go` | قرارداد نام کلیدها در Dragonfly |
| `lease.go` | lease زنده بودن نود + کاندیدهای reap |
| `registry_integration_test.go` | تست یکپارچه در برابر Dragonfly واقعی |

### `pubsub/` — حمل inbox نود-به-نود

| فایل | نقش |
|---|---|
| `transport.go` | کلاینت Redis/Dragonfly **جدا** برای pub/sub (غیر از cache اپ) |
| `publisher.go` | publish یک envelope به کانال inbox مقصد |
| `envelope.go` | marshal/unmarshal واحد روی سیم |
| `node_dispatcher.go` | subscribe به shardهای همین نود و تحویل به `DispatchInbound` |

### `resolver/`

| فایل | نقش |
|---|---|
| `resolver.go` | resolve گیرندگان به `RoutingTable` با cache کوتاه‌عمر محلی (بدون invalidate بین نودی) |

### `localdispatch/`

| فایل | نقش |
|---|---|
| `local_dispatcher.go` | emit فقط به سوکت **محلی** روی Socket.IO in-memory |

### `heartbeat/`

| فایل | نقش |
|---|---|
| `manager.go` | تمدید lease نود، refresh دسته‌ای TTL sessionها، re-assert بعد از lapse، tick reap |

### `epoch/` / `identity/`

| فایل | نقش |
|---|---|
| `epoch/allocator.go` | تولید epoch مونوتونیک محلی (بدون رفت‌وبرگشت به Dragonfly روی هر connect) |
| `identity/node_identity.go` | `NodeID` پایدار فرایند + نام کانال‌های inbox |

### `dedup/`

| فایل | نقش |
|---|---|
| `dedup.go` | جلوگیری از double-emit روی `(messageId, socketId)` با TTL محدود |

### `missreporter/`

| فایل | نقش |
|---|---|
| `kafka.go` | گزارش `DeliveryMiss` به Kafka (`message.delivery.miss`) |
| `log.go` | fallback لاگ وقتی publisher نیست یا publish شکست می‌خورد |

### سایر

| فایل | نقش |
|---|---|
| `metrics/atomic.go` | شمارنده‌های in-process |
| `logadapter/logadapter.go` | پل پورت `Logger` به logger سراسری اپ |

---

## APIهای یخ‌زده (دس نزن بدون تأیید)

از بیرون routing، این قراردادها ثابت‌اند:

| API | کی صدا زده می‌شود |
|---|---|
| `Router.Route` / `Dispatcher.RouteToUser(s)` / `RouteToDevice` | fan-out به user یا user+device |
| `LocalSocketDispatcher.EmitLocal` / `Dispatcher.EmitLocal` | ACK/پاسخ فقط روی همین نود |
| `Register` / `Deregister` | connect / disconnect |
| `Heartbeat.TouchSession` | HEARTBEAT سوکت |

گیرنده هرگز `socketId` یا room نیست — فقط `user` یا `user+device`.

---

## کجا دنبال چه چیزی بگردم؟

| سؤال | جا |
|---|---|
| قانون race روی reconnect؟ | `domain/routing/fence.go` + `dragonfly/scripts.go` |
| مسیر داغ ارسال پیام؟ | `usecase/deliver.go` + `resolver` + `pubsub` |
| تحویل روی نود مقصد؟ | `usecase/dispatch.go` + `localdispatch` |
| چه می‌شود اگر نود بمیرد؟ | `usecase/reap.go` + `heartbeat` + `dragonfly/lease.go` |
| handlerها چه تزریق می‌کنند؟ | `application/routing/dispatcher` |
| مونتاژ DI؟ | `infrastructure/routing/module` و `cmd/gateway` |
