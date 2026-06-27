# Architecture — `socket-gateway-service` (Messenger WebSocket API Gateway)

> Audience: technical stakeholders / client.
> This document is derived **strictly from the source code** of this service. Where a fact could not be determined from the code, it is listed under **Open Questions / TODO** rather than guessed.

---

## 1. Service Overview

**Service name:** `socket-gateway-service` (Go module name). The application identifies itself at runtime as **`api-gateway-websocket`** (`APP_NAME`), and the compiled binary is `socket-gateway-service` / `gateway`.

**Core responsibility:** This service is the **real-time WebSocket / Socket.IO API gateway** of the messenger platform. It terminates persistent client socket connections (web and mobile devices), authenticates each connection against the platform's session store, and brokers all real-time messaging traffic: direct messages (E2E-encrypted, per-device ciphertexts), delivery/seen receipts, typing indicators, chat presence, multi-device sync (delete/clear/pin/archive), device bootstrap sync for new web clients, offline event replay, and WebRTC voice/video call signaling. It does **not** own business data; instead it orchestrates downstream microservices over gRPC, reacts to platform events over Kafka, and persists a per-device event stream for offline recovery.

**Role within the overall system:** It is the single real-time edge for client devices. It provides: (a) a Socket.IO event surface for clients; (b) fan-out of server-side events (received over Kafka from other backend services) to the correct user/device sockets; (c) a durable per-device event substrate (Kafka → Cassandra) enabling deterministic offline replay; and (d) a signaling plane for WebRTC calls fronting a media (SFU) service.

---

## 2. Tech Stack

| Category | Technology | Version (from `go.mod`) |
|---|---|---|
| Language | Go | `go 1.25.0` (toolchain `go1.25.2`) |
| Real-time transport | Socket.IO / Engine.IO (Go port) — `zishang520/socket.io/v2`, `zishang520/engine.io/v2` | `v2.5.0` |
| Socket.IO horizontal scaling | Redis adapter — `zishang520/socket.io-go-redis` | `v1.3.0` |
| Message broker (client) | Apache Kafka via `IBM/sarama` | `v1.43.3` |
| Cache / ephemeral state | Redis — `go-redis/redis/v7` (application cache) and `redis/go-redis/v9` (adapter) | `v7.4.1` / `v9.19.0` |
| Wide-column store | Apache Cassandra via `gocql/gocql` | `v1.7.0` |
| Inter-service RPC | gRPC — `google.golang.org/grpc`, `google.golang.org/protobuf` | `v1.75.0` / `v1.36.6` |
| Dependency injection | Google Wire (compile-time DI) | `v0.7.0` |
| Configuration | `spf13/viper` + `go-viper/mapstructure/v2` | `v1.20.1` / `v2.5.0` |
| IDs | `google/uuid` (UUIDv7 for message/session/call IDs) | `v1.6.0` |
| Kafka SASL/SCRAM auth | `xdg-go/scram` | `v1.2.0` |
| Concurrency utilities | `golang.org/x/sync` (errgroup) | `v0.20.0` |
| Logging | Custom lightweight logger (`pkg/logger`) | in-repo |

**Architecture style:** Clean Architecture / Onion (domain ← application ← infrastructure / interfaces), with compile-time DI via Google Wire.

---

## 3. Folder Structure

```
.
├── cmd/gateway/                  # Entry point: main.go, app.go (lifecycle), Wire wiring (wire.go, wire_gen.go, providers.go)
├── internal/
│   ├── domain/                   # Pure business types & contracts (no infra imports)
│   │   ├── event/                #   Canonical Socket.IO event-name constants (single source of truth)
│   │   ├── messaging/            #   Kafka topic & action constants, message DTOs
│   │   ├── chat/ (directmessage, archivechat, pinchat, chatevent, room), call, presence,
│   │   │   block, contact, group, account, userdevice, deviceevent, deviceeventstore,
│   │   │   devicecheckpoint, notification, socketio, response
│   │   ├── application/
│   │   │   ├── port/             # Interface "ports" (Cache, Emitter, gRPC clients, publishers, etc.)
│   │   │   ├── service/          # ~70 application services (use-case logic, validators, dispatchers)
│   │   │   ├── usecase/          # Socket event use cases (chatjoin, chatleave, typing, heartbeat, disconnect, presence)
│   │   │   ├── messaging/        # Kafka CONSUMER handlers (one package per topic)
│   │   │   ├── cache/keys/       # Centralized Redis key-schema builders
│   │   │   ├── socketsession/    # Per-socket session store, Redis-backed auth validator, extractor, reader
│   │   │   └── response/         # Standard {event, status, data} response envelope builder
│   │   ├── infrastructure/       # Adapters implementing the ports
│   │   │   ├── socketio/         #   Socket.IO HTTP server + Redis adapter + room joiner
│   │   │   ├── messaging/kafka/  #   Async producer, sync producer, consumer-group runner
│   │   │   ├── cassandra/        #   Keyspace bootstrap + device_events / device_seq_checkpoint repos
│   │   │   ├── cache/redis/      #   Redis client (Cache port impl)
│   │   │   ├── grpc/             #   client/, gen/ (protoc output), manager/, interceptor/, retry/
│   │   │   ├── notification/push/#   Push provider (placeholder)
│   │   │   ├── async/            #   Bounded fire-and-forget worker pool
│   │   │   ├── config/           #   Viper config loading + per-concern config structs
│   │   │   └── uuid/             #   UUIDv7 generator
│   │   └── interfaces/socketio/  # Transport adapters (inbound edge)
│   │       ├── handler/          #   ~37 per-event Socket.IO handlers + installer (registrar.go)
│   │       ├── identify/         #   IDENTIFY handshake handler
│   │       └── hello/            #   HELLO connect hook
├── pkg/logger/                   # Reusable structured logger
├── proto/                        # .proto definitions for 5 downstream gRPC services
├── devops/                       # Dockerfile.stage, docker-compose-stage.yml, GitLab CI pipelines
├── docs/                         # Supplementary docs
├── Makefile, go.mod, .env.example, README.md
```

**Architectural layering (dependency direction is inward):**
- **`domain/`** — framework-free types and contracts.
- **`application/`** — use-case orchestration, services, ports (interfaces). Depends only on `domain/`.
- **`infrastructure/`** — concrete adapters (Socket.IO, Kafka, Cassandra, Redis, gRPC) implementing application ports.
- **`interfaces/`** — inbound transport edge (Socket.IO handlers) translating wire events into use-case calls.
- **`cmd/gateway/`** — composition root: loads config, builds the graph via Wire, runs startup health checks, manages graceful shutdown.

---

## 4. Inbound APIs & Interfaces

This service does **not** expose a REST/HTTP business API or GraphQL. Its inbound surface is **Socket.IO** events plus **Kafka** consumers.

### 4.1 Wire model (important)

- Transport: **Socket.IO v4 over Engine.IO** (WebSocket-only by default; long-polling disabled via `SOCKETIO_TRANSPORT_WEBSOCKET_ONLY=true`).
- **Every server → client frame** is emitted on the **fixed Socket.IO channel `"message"`**; the actual event type lives inside the JSON payload as `{ "event": <NAME>, "status": "success"|"error", "data": {...} }`.
- Client → server frames use the real event name as the Socket.IO event name (e.g. `IDENTIFY`, `DIRECT_MESSAGE_SEND`).
- Standard error envelopes (data is always `{}`): `BAD_REQUEST`, `ACCESS_DENIED`, `NOT_FOUND`, `INTERNAL_SERVER_ERROR`, plus the sync sub-domain channel `sync:error` (`{code}`).

### 4.2 Connection lifecycle & authentication

| Step | Event | Auth | Notes |
|---|---|---|---|
| Connect | `HELLO` (server → client, connect hook) | — | Extracts session id from handshake; if missing, **disconnects** silently. |
| Handshake | `IDENTIFY` (client → server) | **Bypasses** auth middleware (it *populates* the session) | Extracts `x-session-id` (handshake auth) or `sessionId` cookie; reads `auth:session:{sessionId}` from Redis; on success stores the session, joins personal/device rooms, replies `IDENTIFY_ACK`, and triggers offline replay if behind. Invalid/expired → **disconnect**. |
| Every other event | — | **Auth-gated** | The `socket.Use` middleware re-reads the session from Redis on every event (instant revocation); on failure emits `ACCESS_DENIED` / `INTERNAL_SERVER_ERROR` and blocks the handler. |
| Disconnect | `disconnect` | — | Cleans up rooms, online-device sets, presence (gRPC `DeviceOffline`), checkpoint write, and deletes the session entry. |

### 4.3 Inbound Socket.IO events (client → server)

All events below are **auth-gated** (require a prior `IDENTIFY`) unless stated. "Input" = inbound payload fields; "Output" = server response event(s).

#### Auth & lifecycle
| Event | Description | Input | Output |
|---|---|---|---|
| `IDENTIFY` | Session resolution / handshake (auth bypass) | `{ lastDeviceEventSeq?: int64 }` (+ session id from handshake) | `IDENTIFY_ACK` `{ profile{id}, config{socket{…}}, devices[] }`; possibly first `DEVICE_EVENT_BATCH` |
| `HEARTBEAT` | Keepalive ping | — | `HEARTBEAT_ACK` |

#### Chat membership & messaging
| Event | Description | Input | Output |
|---|---|---|---|
| `CHAT_JOIN` | Open a chat; fetch privacy-gated presence | `{ chatId, chatType, receiverId? }` | `CHAT_JOIN_ACK` (presence) |
| `CHAT_LEAVE` | Close a chat (fire-and-forget) | `{ chatId }` | — |
| `DIRECT_MESSAGE_SEND` | Send E2E direct message (per-device ciphertexts) | `{ chatId, receiverUserId, messageType, timestamp, replyToMessageId?, isForward, envelopes[] }` | `DIRECT_MESSAGE_SEND_RESPONSE` `{ messageId, clientMessageId }`; async fan-out + push |
| `EDIT_DIRECT_MESSAGE` | Edit a message (per-device ciphertexts) | `{ chatId, messageId, receiverUserId, envelopes[] }` | `EDIT_DIRECT_MESSAGE_RESPONSE` `{ chatId, messageId }`; fan-out |
| `DIRECT_MESSAGE_DELIVERED_ACK` | Delivery receipt | `{ chatId, messageId }` | Echo + `DIRECT_MESSAGE_DELIVERED_CONFIRM` to sender (first device only) |
| `DIRECT_MESSAGE_SEEN_ACK` | Read receipt | `{ chatId, messageId }` | Echo + `DIRECT_MESSAGE_SEEN` to sender (first device only) |

#### Multi-device sync (top-level array payloads of `{deviceId, ciphertext, …}`)
| Event | Description | Output |
|---|---|---|
| `DIRECT_MESSAGE_DELETE_FOR_ME_SYNC` | Sync delete-for-me to own devices | `…_ACK` |
| `DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC` | Sync delete-for-everyone (receiver + sender companions) | `…_ACK` |
| `DIRECT_MESSAGE_CLEAR_SYNC` | Sync clear-chat to own devices | `…_ACK` |
| `DIRECT_MESSAGE_DELETE_CHAT_SYNC` | Sync delete-chat to own devices | `…_ACK` |
| `PIN_CHAT_SYNC` | Sync pin-chat to own devices | `PIN_CHAT_SYNC_ACK` |
| `ARCHIVE_CHAT_SYNC` | Sync archive-chat to own devices | `ARCHIVE_CHAT_SYNC_ACK` |

#### Typing, presence & device queries
| Event | Description | Input | Output |
|---|---|---|---|
| `CHAT_TYPING_START` | "typing…" (fire-and-forget) | `{ chatId, chatType, messageType?, receiverId? }` | broadcast to recipients |
| `CHAT_TYPING_END` | "stopped typing" (fire-and-forget) | `{ chatId, chatType, receiverId? }` | broadcast to recipients |
| `user:presence:update` | Query a user's presence (privacy-gated) | `{ userId }` | `user:presence:update` (status, lastSeen) |
| `GET_MY_DEVICES` | List own *other* device IDs | — | `GET_MY_DEVICES_ACK` `{ devices[] }` |
| `GET_MY_FULL_DEVICES` | **Admin-only**: full device metadata | — | `GET_MY_FULL_DEVICES_ACK` `{ devices[] }` |
| `GET_USER_DEVICES` | List another user's device IDs | `{ userId }` (≠ self) | `GET_USER_DEVICES_ACK` `{ devices[] }` |

#### Offline replay & bootstrap sync
| Event | Description | Input | Output |
|---|---|---|---|
| `DEVICE_SYNC_NEXT` | Paginate offline event replay | `{ lastDeviceEventSeq }` | `DEVICE_EVENT_BATCH` `{ events[], nextSeq, hasMore }` |
| `sync:device:request_bootstrap` | New web client requests bootstrap (admin rejected) | `{ requestId(uuidv7), timestamp }` | `sync:device:bootstrap:started`; notifies primary via `sync:device:bootstrap:requested` |
| `sync:device:bootstrap:accepted` | Primary (mobile) accepts bootstrap | `{ sessionId, targetDeviceId, chatsCount }` | silent; emits `sync:device:bootstrap:start_transfer` |
| `sync:device:bootstrap:batch` | Primary streams one ordered batch | `{ sessionId, targetDeviceId, batchIndex, conversations[] }` | `sync:device:bootstrap:batch:ack`; relays `sync:device:bootstrap:data` to web device |
| `sync:device:bootstrap:data:ack` | Web acks a relayed batch | `{ sessionId, batchIndex }` | `sync:device:bootstrap:data:ack` `{ sessionId, batchIndex, isLastBatch }` |
| `sync:device:bootstrap:session:info` | Read-only session state query | `{ deviceId }` | session info `{ primaryDeviceId, nextBatchIndex, totalBatches, chatsBatchSize, lastDeliveredBatch, targetDeviceId, status, ackedBatches[]? }` |

#### WebRTC call signaling
| Event | Description | Input | Output |
|---|---|---|---|
| `call:start` | Initiate a call (block-checked, fail-closed) | `{ calleeId, callType, chatType }` | `call:ringing` (caller) + `call:incoming` (callee) |
| `call:reject` | Decline a call | `{ callRoomId }` | `call:rejected` |
| `call:accept` | Accept a call; receive TURN config | `{ callRoomId }` | `call:accepted` `{ callRoomId, config{urls,credential} }` |
| `call:join` | Join the media room | `{ callRoomId }` | `call:join:ack` `{ routerRtpCapabilities }` |
| `call:create:webrtc` | Create a WebRTC transport | `{ callRoomId, direction }` | `call:create:webrtc:ack` `{ id, iceParameters, iceCandidates, dtlsParameters }` |
| `call:connect:webrtc` | Provide DTLS params | `{ callRoomId, transportId, dtlsParameters }` | `call:connect:webrtc:ack` `{ connected }` |
| `call:produce` | Publish a media track | `{ callRoomId, transportId, kind, rtpParameters }` | `call:produce:ack` `{ producerId }` + `call:new:producer` to room |
| `call:consume` | Subscribe to a producer | `{ callRoomId, producerId }` | `call:consume:ack` `{ id, kind, rtpParameters }` |
| `call:get:producers` | List active producers (joiner catch-up) | `{ callRoomId }` | `call:get:producers:ack` `{ producers[] }` |
| `call:mute` | Mute a producer (fire-and-forget) | `{ callRoomId, producerId }` | — (error → `call:notfound`) |
| `call:leaved` | Leave/end a call | `{ callRoomId }` | `call:ended` `{ callRoomId, userId }` to room |

> The complete canonical list of event-name constants lives in `internal/domain/event/events.go`.

### 4.4 Inbound Kafka consumers (other services → this gateway)

A single Sarama consumer group (`KAFKA_CONSUMER_GROUP`) subscribes to the union of all registered handler topics. Most messages use a generic `KafkaEnvelope[T]` (action discriminator + typed `data`). On handler error the offset is still committed (skip semantics; no DLQ wired).

| Topic | Purpose | Action(s) | Resulting client event(s) |
|---|---|---|---|
| `user-contacts-updated` | Contact list sync | — | `user:sync:contacts` → user's personal room |
| `user-blocking-events` | Block/unblock notifications | `UserBlocked`, `UserUnblocked` (`user-blocked-populate` = cache warmup) | `USER_BLOCKED` / `USER_UNBLOCKED` |
| `user-account-settings-updated` | Profile / avatar changes | `UserProfileUpdated`, `UserProfilePictureUpdated` | `user:update:profile`, `user:update:profile:picture` (fan-out to contacts) |
| `group-membership-changed` | Group membership changes | `membership_removed/leaved/added/created` | `group:user:self:*`, `group:user:*`, `group:membership:created` |
| `user-presence` | Presence transitions | `user-presence-update` | (handler present; processing per code) |
| `group-chat-events` | Group chat events | `messages_deleted`, `group_cleared`, `message_fully_read` | `group:message:clear`, `group:message:fully:seen` (deletion parsing) |
| `device-event-store` | **In-process** durable per-device event stream | — | persisted to Cassandra (offline replay source) |
| `send-notification` | Push-notification requests | — | invokes push provider (placeholder) |
| `user.sessions.logout_requested` | Revoke specific device sessions | `logout-requested` | `SESSION_LOGOUT` per device (isolated failures) |
| `user.devices.changed` | Device list changed | `user-devices-changed` | `USER_DEVICES_CHANGED` (trigger; client re-queries) |
| `key_bundle.opk.low` | One-time-prekey replenishment needed | — | `DEVICE_OPK_LOW` to the device |
| `user.profile-picture.events` | Avatar uploaded/deleted | `profile_picture.uploaded/deleted` | (per handler) |

> Topic & action strings are defined in `internal/domain/messaging/topics.go`; consumer handlers live in `internal/application/messaging/<topic>/`.

### 4.5 gRPC / GraphQL

This service exposes **no** inbound gRPC or GraphQL server. It is a gRPC **client** only (see §5).

---

## 5. Outbound Communication

### 5.1 Synchronous — gRPC clients (request/response)

Connection management: `internal/infrastructure/grpc/manager/` with an `x-api-key` metadata interceptor (`<SERVICE>_GRPC_API_KEY`) and a retry policy (`internal/infrastructure/grpc/retry/`: retries on `UNAVAILABLE` / `DEADLINE_EXCEEDED`, exponential backoff). Connections are lazy (no startup health check).

| Destination service | Protocol | Purpose / RPC methods (as called by this gateway) |
|---|---|---|
| **user_presence** (`USER_PRESENCE_GRPC_*`) | gRPC | `DeviceOnline`, `DeviceHeartbeat`, `DeviceOffline`, `IsUserOnline` — device presence lifecycle |
| **user_account** (`USER_ACCOUNT_GRPC_*`) | gRPC | `GetUserPrivacySettings`, `GetUserNotificationSettings` — privacy/notification gating |
| **group_chat** (`GROUP_CHAT_GRPC_*`) | gRPC | `GetUserGroups`, `GetGroupUsers` — group membership lookups |
| **media** (SFU) (`MEDIA_GRPC_*`) | gRPC | `CreateRoom`, `LeaveRoom`, `EndRoom`, `CreateWebRtcTransport`, `ConnectWebRtcTransport`, `Produce`, `Consume`, `GetProducers`, `MuteProducer`, `UnmuteProducer`, `CoturnConfig` — WebRTC call signaling & TURN config |
| **user_device_cache** (signal-keys-service) (`USER_DEVICE_CACHE_GRPC_*`) | gRPC | `CacheUserDevices` — request a refresh of the server-side device cache |

### 5.2 Asynchronous — Kafka producers (event/queue)

| Destination topic | Producer | Type | Purpose / schema |
|---|---|---|---|
| `device-event-store` | `deviceeventstorepublisher` (sync producer; **key = deviceId** for per-device ordering) | Async (detached, fire-and-forget at emit time) | Durable per-device event: `{ deviceId, userId, deviceSeq, eventType, payload(JSON string), createdAt(RFC3339) }`. Consumed in-process → Cassandra. |
| `send-notification` | `notificationpublisher` (sync producer; key = first recipient userId) | Sync (idempotent, `WaitForAll`) | Push request: `{ userIds[], notificationType, payload{} }` (e.g. `chat:direct:new`). |

### 5.3 Data stores & infrastructure (resources)

| Resource | Type | Usage |
|---|---|---|
| **Redis** | Cache / ephemeral state (sync) | Auth session reads (`auth:session:*`), presence, online-device sets, active-chat sessions, delivery/seen ack hashes, call state, bootstrap sync sessions/batches, and the Socket.IO Redis adapter (Pub/Sub fan-out across instances). |
| **Cassandra** | Wide-column store (sync) | Durable per-device event stream + per-device sequence checkpoints (offline replay). |
| **Kafka** | Broker (async, both producer & consumer) | Inbound platform events (§4.4) and outbound device-event-store / send-notification (§5.2). |
| **Push provider (FCM/APNS)** | External (async) | Placeholder only — `internal/infrastructure/notification/push/` logs intent and returns success; real FCM/APNS integration is a documented TODO. |

---

## 6. Data Model

### 6.1 Persistent store — Cassandra

Keyspace: `CASSANDRA_KEYSPACE` (default `gateway`), **auto-created at startup** (`CREATE KEYSPACE IF NOT EXISTS …`) using `SimpleStrategy` (no datacenter) or `NetworkTopologyStrategy` (datacenter set) with `CASSANDRA_REPLICATION_FACTOR`.

**Table `device_events`** — durable per-device event log (source of truth for offline replay):

| Column | Type | Key | Notes |
|---|---|---|---|
| `device_id` | TEXT | Partition key | Co-locates a device's events |
| `device_seq` | BIGINT | Clustering key (ASC) | Monotonic per-device sequence |
| `user_id` | TEXT | | Device owner |
| `event_type` | TEXT | | Event-type discriminator |
| `payload` | BLOB | | E2E ciphertext / JSON bytes |
| `created_at` | TIMESTAMP | | |

Properties: `TimeWindowCompactionStrategy` (1-day windows), `default_time_to_live = 31536000` (1 year).

**Table `device_seq_checkpoint`** — last allocated sequence per device:

| Column | Type | Key | Notes |
|---|---|---|---|
| `device_id` | TEXT | Primary key | One row per device |
| `last_device_seq` | BIGINT | | Last allocated sequence |
| `checkpointed_at` | TIMESTAMP | | Written on disconnect |

> Cassandra has no enforced foreign keys; `device_events` and `device_seq_checkpoint` are logically joined on `device_id`.

### 6.2 Ephemeral store — Redis key schemas (selected)

Redis is key-value (not relational). Representative key families (`internal/application/cache/keys/`):

| Key pattern | Structure | Stores |
|---|---|---|
| `auth:session:{sessionId}` | STRING | Auth service session blob (read-only by gateway) |
| `presence:{userId}` / `presence:last_seen:{userId}` | SET / STRING | Online device IDs / last-seen ms |
| `user:{userId}:online-devices` | SET | Currently-connected device IDs (gateway-owned) |
| `user:{userId}:devices` | HASH | Registered devices (cross-service) |
| `chat:activate:{chatId}:users`, `user:activate:{userId}:chats` | SET | Active-chat sessions |
| `deliveryAck:{chatId:userId}`, `seenAck:{chatId:userId}` | HASH | Delivery/seen receipts (per-field TTL) |
| `call:room:{callRoomId}` / `call:members:{callRoomId}` | HASH / SET | Call signaling state |
| `sync:device:bootstrap:session:{deviceId}` | STRING (TTL 2h) | Bootstrap session |
| `sync:device:bootstrap:batches:{sessionId}:{batchIndex}` | STRING (TTL 2h) | Persisted bootstrap batch |
| `sync:device:bootstrap:data:acked:{sessionId}` | SET (TTL 2h) | Acked batch indices |
| `block:user:{userId}`, `contacts:{userId}:{in,out}going` | SET | Block / contact graph (cross-service) |
| `group:members:{groupId}` | HASH | Group membership (cross-service) |
| `admin:online-device:{userId}` | STRING (TTL 30m) | Admin device tracking |

### 6.3 ERD (Cassandra)

```mermaid
erDiagram
    DEVICE_EVENTS {
        TEXT device_id PK "partition key"
        BIGINT device_seq PK "clustering ASC"
        TEXT user_id
        TEXT event_type
        BLOB payload
        TIMESTAMP created_at
    }
    DEVICE_SEQ_CHECKPOINT {
        TEXT device_id PK
        BIGINT last_device_seq
        TIMESTAMP checkpointed_at
    }
    DEVICE_SEQ_CHECKPOINT ||--o{ DEVICE_EVENTS : "device_id (logical, per-device stream)"
```

---

## 7. Configuration & Environment Variables

Loaded by Viper from `.env` + OS env at startup; missing required values fail fast. Sensitive values are masked below.

| Variable | Purpose | Example / Default | Required |
|---|---|---|---|
| `APP_NAME` | Service name | `api-gateway-websocket` | Optional |
| `APP_ENV` | Environment | `development` | Optional |
| `APP_PORT` | HTTP/Socket.IO listen port | `8080` | Required |
| `REDIS_ADDR` | Redis address | `localhost:6379` | Required |
| `REDIS_PASSWORD` | Redis password | `****` | Optional |
| `REDIS_DB` / `REDIS_POOL_SIZE` / `REDIS_MIN_IDLE_CONNS` | Redis db / pool sizing | `0` / `100` / `10` | Optional |
| `KAFKA_BROKERS` | Comma-separated brokers | `localhost:9092` | Required |
| `KAFKA_CLIENT_ID` / `KAFKA_CONSUMER_GROUP` | Kafka client id / consumer group | `api-gateway` / `gateway-group` | Required |
| `KAFKA_SASL_ENABLED` / `KAFKA_SASL_MECHANISM` | SASL toggle / mechanism (`PLAIN`,`SCRAM-SHA-256/512`) | `false` / `PLAIN` | Optional |
| `KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD` | SASL credentials | `****` | Conditional |
| `KAFKA_TLS_ENABLED` / `KAFKA_TLS_INSECURE_SKIP_VERIFY` | Kafka TLS | `false` / `false` | Optional |
| `SOCKETIO_PATH` | Socket.IO mount path | `/socket.io/` | Optional |
| `SOCKETIO_PING_INTERVAL` / `SOCKETIO_PING_TIMEOUT` | Engine.IO ping cadence/timeout | `25s` / `20s` | Optional |
| `SOCKETIO_MAX_HTTP_BUFFER_SIZE` | Max frame size (bytes) | `1048576` | Optional |
| `SOCKETIO_TRANSPORT_WEBSOCKET_ONLY` | Force WebSocket | `true` | Optional |
| `SOCKETIO_CORS_ALLOWED_ORIGINS` / `SOCKETIO_CORS_ALLOW_CREDENTIALS` | CORS allow-list / credentials | `*` / `true` | Optional |
| `SOCKETIO_ADAPTER_CHANNEL_PREFIX` | Redis adapter Pub/Sub prefix | `socket.io` | Optional |
| `<SVC>_GRPC_HOST/PORT` | gRPC peer host/port (SVC ∈ USER_PRESENCE, USER_ACCOUNT, GROUP_CHAT, MEDIA, USER_DEVICE_CACHE) | `localhost` / `50051…50054` | Required |
| `<SVC>_GRPC_API_KEY` | gRPC `x-api-key` | `****` | Required |
| `<SVC>_GRPC_TIMEOUT` / `_KEEPALIVE_*` / `_INSECURE` | Per-peer timeout / keepalive / TLS toggle | `5s` / `30s,10s` / `true` | Optional |
| `ASYNC_RUNNER_TASK_TIMEOUT/SHUTDOWN_GRACE/WORKERS/QUEUE_SIZE` | Background worker pool | `5s` / `10s` / `64` / `10000` | Optional |
| `ACTIVE_CHAT_SESSION_TTL` | Active-chat record TTL | `10m` | Optional |
| `DEVICE_REPLAY_BATCH_SIZE` | Replay page size | `100` | Optional |
| `CHATS_BATCH_SIZE` | Bootstrap chats-per-batch (→ `totalBatches`) | `5` (soft-corrected to positive) | Optional |
| `CASSANDRA_HOSTS` / `CASSANDRA_PORT` / `CASSANDRA_KEYSPACE` | Cassandra cluster / keyspace | `localhost` / `9042` / `gateway` | Required |
| `CASSANDRA_DATACENTER` | DC-aware routing & replication strategy | _(empty)_ | Optional |
| `CASSANDRA_USERNAME` / `CASSANDRA_PASSWORD` | Auth (both or neither) | `****` | Optional |
| `CASSANDRA_TLS_*` | TLS (`ENABLED`, `CA_PATH`, `CERT_PATH`, `KEY_PATH`, `INSECURE_SKIP_VERIFY`) | `false` | Optional |
| `CASSANDRA_CONSISTENCY` / `CASSANDRA_SERIAL_CONSISTENCY` | Consistency levels | `LOCAL_QUORUM` / `LOCAL_SERIAL` | Optional |
| `CASSANDRA_CONNECT_TIMEOUT` / `CASSANDRA_TIMEOUT` / `CASSANDRA_WRITE_TIMEOUT` | Timeouts | `10s` / `5s` / `5s` | Optional |
| `CASSANDRA_NUM_CONNS` | Conns per host | `2` | Optional |
| `CASSANDRA_REPLICATION_FACTOR` | Auto-create RF | `1` | Optional |
| `CASSANDRA_RETRY_NUM_RETRIES` / `_MIN_INTERVAL` / `_MAX_INTERVAL` | Retry backoff | `3` / `100ms` / `10s` | Optional |

---

## 8. Authentication & Security

- **Mechanism:** Session-token based, delegated to the platform's auth service. On `IDENTIFY`, the gateway extracts the session id from the Socket.IO handshake (`x-session-id` in auth payload, fallback `sessionId` cookie) and reads `auth:session:{sessionId}` (a JSON `UserSessionData{ sessionId, userId, deviceId, role, ipAddress, platform, displayName }`) written by the auth service in Redis. The gateway is **read-only** on these keys.
- **Per-event re-validation:** A registry-wide `socket.Use` middleware re-reads the session from Redis on **every** inbound event (instant revocation). Outcomes: valid → proceed; denied → `ACCESS_DENIED` + block; infra error → `INTERNAL_SERVER_ERROR` + block. Only `IDENTIFY` is allow-listed to bypass (it populates the store).
- **Roles / permissions:** Authorization is via the session `role` field (`IsAdmin()` = `role == "admin"`). Admin gates observed: `GET_MY_FULL_DEVICES` (admin-only); `sync:device:request_bootstrap` (admins rejected — web-device-only); `sync:device:bootstrap:session:info` (admins exempt from the device-match check).
- **Transport security:** CORS is configurable (`SOCKETIO_CORS_ALLOWED_ORIGINS`, default `*`, with credentials allowed). gRPC uses an `x-api-key` per peer and an `_INSECURE` toggle (TLS optional). Kafka supports SASL (PLAIN/SCRAM) + TLS. Cassandra supports auth + TLS (with `INSECURE_SKIP_VERIFY` flagged "must be false in production").
- **Content confidentiality:** Message payloads are **end-to-end encrypted per device** (`envelopes[]` of `{deviceId, ciphertext}`); the gateway routes ciphertext and never decrypts it. Persisted `device_events.payload` is the ciphertext blob.
- **Privacy gating:** Presence and `CHAT_JOIN` responses are filtered through user privacy settings (gRPC `GetUserPrivacySettings`) and block/contact status.
- **Other observed practices:** TURN credentials are socket-scoped and never logged or sent to non-accepting callee devices; block checks on call start are **fail-closed**; disconnect cleanup is ordered to avoid races.

---

## 9. Internal Service Architecture Diagram

```mermaid
flowchart TD
    subgraph Clients
        WEB[Web / Mobile devices]
    end

    WEB <-->|Socket.IO / WebSocket| SIO[Socket.IO Server<br/>internal/infrastructure/socketio]

    SIO --> IDF{IDENTIFY +<br/>Auth middleware<br/>socket.Use}
    IDF -->|read auth:session| REDIS[(Redis)]
    IDF --> HANDLERS[Inbound event handlers<br/>internal/interfaces/socketio/handler]

    HANDLERS --> UC[Application use cases & services<br/>internal/application]

    UC -->|presence / privacy / groups / media| GRPC[gRPC clients]
    GRPC --> UPS[(user_presence)]
    GRPC --> UAC[(user_account)]
    GRPC --> GRC[(group_chat)]
    GRPC --> MED[(media / SFU)]
    GRPC --> UDC[(user_device_cache)]

    UC -->|ephemeral state| REDIS
    UC -->|publish device events| DISP[EventDispatcher]
    DISP -->|key=deviceId, async| KAFKA[(Kafka)]
    UC -->|push request| KAFKA

    KAFKA -->|device-event-store| DES[deviceeventstore consumer]
    DES -->|persist| CASS[(Cassandra<br/>device_events)]

    KAFKA -->|platform events| CONS[Kafka consumers<br/>internal/application/messaging]
    CONS -->|emit to rooms| EMIT[Emitter]
    EMIT --> SIO

    SIO <-->|Pub/Sub fan-out across instances| REDIS

    DISCO[Disconnect handler] -->|DeviceOffline, checkpoint| GRPC
    DISCO -->|checkpoint write| CASS
```

---

## 10. Build & Deployment

**Local build / run (`Makefile`):**
- `make build` → `go build -o bin/gateway ./cmd/gateway`
- `make run` → `go run ./cmd/gateway`
- `make wire` → regenerate Wire DI graph
- `make proto` / `make proto-tools` → regenerate gRPC stubs
- `make tidy` / `make clean`

**Runtime:**
- Listens on `APP_PORT` (default `8080`), binding `:{APP_PORT}` via a standard `net/http` server that mounts the Engine.IO/Socket.IO handler (HTTP `Mux()` is available for additional routes such as health/metrics, but no such routes are registered in code).
- **Health checks** run at **startup only** (internal, not an HTTP endpoint): Redis, Socket.IO Redis adapter, Kafka producer, Kafka consumer, Kafka sync producer, Cassandra. Startup fails (exit code `2`) if any check fails.
- **Graceful shutdown** on SIGINT/SIGTERM with a 30s bound, closing resources in reverse dependency order (Socket.IO → adapter → async runner → gRPC manager → Kafka consumer/producers → Redis → Cassandra).
- Exit codes: `1` init, `2` health-check, `3` run.

**Container (`devops/dockerfiles/Dockerfile.stage`):**
- Multi-stage: `golang:1.25.0` builder → statically-linked binary (`CGO_ENABLED=0`, `-w -s`, static) → `alpine:3.20-tools` runtime with CA certs + tzdata.
- `EXPOSE 80`; `CMD ["./socket-gateway-service"]`. Config injected via mounted `.env`.

**Deployment (`devops/docker-compose-stage.yml`):**
- Single service `socket-gateway-service` on external `shared_network`, `restart: always`, mounts `.env` and `./logs`; an `extra_hosts` entry pins `media-service`. No compose-level healthcheck or published ports declared.

**CI/CD (GitLab — `devops/.gitlab-ci.yml` + `pipes-stage/`):**
- Two stages: **startup-stage** (decode base64 secrets: docker registry, app config, SSH server credentials → artifacts) and **deploy-stage-pipeline**:
  - `build-and-push-stage`: `docker build` with `Dockerfile.stage`, tag = `$CI_PIPELINE_ID`, push to the private registry.
  - `publish-to-server-stage`: SCP the compose file + `.env` to the stage server over SSH and `docker compose … up -d`.
- Triggers on branches `stage` and `feature-test`; runner tag `matfa-software-project`.

---

## 11. Open Questions / TODO

- **Port mismatch:** the binary binds `APP_PORT` (default `8080`), but `Dockerfile.stage` declares `EXPOSE 80` and `docker-compose-stage.yml` publishes no ports. The effective external port depends on the deployed `.env` `APP_PORT` and the (external) reverse proxy / network config, which are not in this repo.
- **No HTTP health/readiness endpoint:** health checks are startup-only; there is no liveness/readiness HTTP route for the orchestrator (the Socket.IO server exposes a `Mux()` hook, but no routes are registered). Container/compose has no healthcheck.
- **Push notifications are a placeholder:** `internal/infrastructure/notification/push/` only logs intent; FCM/APNS integration (credentials, device-token lookup, channel routing) is an explicit TODO.
- **`send-notification` topology:** this gateway both publishes to and consumes `send-notification`; whether other services also participate in this topic (and the full notification contract) is not determinable from this repo alone.
- **`user_device_cache` gRPC client** is wired in DI but, per the `.env.example` comment, may currently have no active callers ("zero consumers; future feature phases will inject the client").
- **Some Kafka consumers are partial:** e.g. group `messages_deleted` and presence/profile-picture handlers parse/log but defer the realtime fan-out per in-code comments.
- **No automated tests / test suite** are present in the repository; there is no test stage in CI.
- **Production replication / DC topology, broker SASL credentials, TLS material, and the reverse-proxy/ingress** are environment-supplied (base64 secrets in CI) and not present in the repo.
- **README** is the default GitLab template and does not describe the service.
