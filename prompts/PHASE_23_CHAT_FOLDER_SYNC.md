# Phase 23 — `chat:folder:sync` (clone of `ARCHIVE_CHAT_SYNC`)

## 0. What this phase is

Add one inbound Socket.IO event that syncs **encrypted chat-folder
state** to the user's companion devices. The gateway never sees
folder title or chat ids — they live inside each device's
ciphertext, same as pin / archive.

**Reference (copy, then rename).** If this prompt and a reference
disagree on Bind / decode / Persist / ack / Emit / Wire / tests,
**the reference wins.**

| Role | Path |
|---|---|
| Domain DTO + bounds | `internal/domain/chat/archivechat/` |
| Validation | `internal/domain/chat/archivechat/validate.go` + `validate_test.go` |
| Persist + `Emit` | `internal/application/service/archivechatsyncpersist/` |
| Targets + wire transformer | `internal/application/service/archivechatsync/` |
| Handler (`Persist` → ack → `persist.Emit`) | `internal/interfaces/socketio/handler/directchat/archivechatsync/handler.go` |
| Handler tests (order append → ack → emit) | `…/archivechatsync/handler_test.go` |
| DeviceEvent type + payload | `internal/domain/deviceevent/types.go` |
| Events | `internal/domain/event/events.go` (next to `ArchiveChatSync`) |
| Rate limit + lane + registrars + wire mappings | `cmd/gateway/providers.go` |
| Wire | `cmd/gateway/wire.go` + `make wire` |
| Coverage | `cmd/gateway/ratelimit_registry_test.go`, `cmd/gateway/socket_lanes_test.go` |

Do **not** start from group hide/clear (`RouteToUser` of plaintext
ack). Those are not DeviceEventStore flows.

### Not in this phase

- GMS / group-service
- CRUD events (`create` / `update` / `delete` / `get`)
- Plaintext `title` / `chatId` / `folderId` on the wire
- Kafka / push
- Changing pin or archive

---

## 1. Closed decisions — do not re-litigate

1. **Inbound name:** `chat:folder:sync` (colon, not
   `CHAT_FOLDER_SYNC`).
2. **Ack name:** `chat:folder:sync:ack`. Empty `data` `{}`.
3. **Outbound companion frame:** same event string
   `chat:folder:sync` (like archive: inbound and companion share
   the name). Data:
   `{ deviceEventSeq, senderDeviceId, ciphertext }`.
4. **Input:** a **top-level JSON array** (no wrapping object) of
   `{ "deviceId": "<uuidv7>", "ciphertext": "<standard base64>" }`.
   Bounds **1..2**. Reuse `validate.DeviceCiphertexts` (same rules
   as archive: UUIDv7 deviceId, non-empty valid base64, max
   ciphertext length).
5. **Flow (must match archive handler):**

   ```
   Persist(ctx, in) → EmitLocal(ack {}) → persist.Emit(ctx, persisted)
   ```

   Persist failure → return error → `INTERNAL_SERVER_ERROR`, no
   ack, no emit. Ack emit is after Persist; `Emit` still runs if
   ack fails (events are durable). Then return ack error if any.
6. **DeviceEventStore:** one `AppendBatch`, no idempotency keys.
   `event_type` = `"chat:folder:sync"`. Originating device
   excluded. Duplicate `deviceId` keeps first. Empty targets
   (only self in the array) → no RPC, still `{}` ack, `Emit` no-op.
7. **Only the user's own companion devices.** Not the chat
   partner. Not `RouteToUsers` of a group roster.
8. **Inbound count 58 → 59.**
9. **Lane:** `lanes.ChatPin` (next to pin/archive).
   **Rate limit:** `mutate` (same as `ArchiveChatSync`).
10. **This phase needs `make wire`.** New handler + persist
    service are new providers.

---

## 2. Task list

### Task 1 — Domain

`internal/domain/chat/chatfolder/` (twin of `archivechat/`):

```go
const (
	MinChatFolderSyncCiphertextsPerEvent = 1
	MaxChatFolderSyncCiphertextsPerEvent = 2
)

type ChatFolderSyncDeviceCiphertext struct {
	DeviceID   string `json:"deviceId"`
	Ciphertext string `json:"ciphertext"`
}

type ChatFolderSyncPayload []ChatFolderSyncDeviceCiphertext

type ChatFolderSyncAckPayload struct{}

type ChatFolderSyncDispatchInput struct {
	UserID              string
	OriginatingDeviceID string
	Ciphertexts         []ChatFolderSyncDeviceCiphertext
}
```

`Validate()` = `validate.DeviceCiphertexts("payload", …)` exactly
like archive. Copy `validate_test.go` and rename types / bounds
comments.

### Task 2 — DeviceEvent + socket event names

`internal/domain/deviceevent/types.go`:

```go
	// EventTypeChatFolderSynced — companion fanout of
	// chat:folder:sync. Same string as the wire event.
	EventTypeChatFolderSynced EventType = "chat:folder:sync"
```

Internal payload (twin of `ChatArchivedPayload`; timestamp off
the wire):

```go
type ChatFolderSyncedPayload struct {
	SenderDeviceID string `json:"senderDeviceId"`
	Ciphertext     string `json:"ciphertext"`
	SyncedAt       int64  `json:"syncedAt"`
}
```

Add the new type to `types_test.go` (`TestEventTypeWireConstants`
+ `TestEventTypesAreUnique`).

`internal/domain/event/events.go` next to archive:

```go
	// ChatFolderSync — encrypted chat-folder snapshot to companion
	// devices. Top-level [{deviceId, ciphertext}] (1..2). Gateway
	// never decrypts. Persist one DeviceEventStore AppendBatch
	// (event_type chat:folder:sync, no idempotency keys), ack {},
	// then emit with store-assigned seqs. Originating device
	// excluded.
	ChatFolderSync    = "chat:folder:sync"
	ChatFolderSyncAck = "chat:folder:sync:ack"
```

### Task 3 — `chatfoldersync` + `chatfoldersyncpersist`

Clone:

- `internal/application/service/archivechatsync/`
  → `internal/application/service/chatfoldersync/`
- `internal/application/service/archivechatsyncpersist/`
  → `internal/application/service/chatfoldersyncpersist/`

Rename every archive identifier. Keep behavior:

| Archive | Folder |
|---|---|
| `EventTypeChatArchived` | `EventTypeChatFolderSynced` |
| `ChatArchivedPayload` / `ArchivedAt` | `ChatFolderSyncedPayload` / `SyncedAt` |
| `WireEventArchiveChatSync = "ARCHIVE_CHAT_SYNC"` | `WireEventChatFolderSync = "chat:folder:sync"` |
| `toArchiveChatSyncWirePayload` | `toChatFolderSyncWirePayload` |
| `WireMappings()` | register the new event type + decoder |

Wire `data` (three fields only):

```json
{
  "event": "chat:folder:sync",
  "status": "success",
  "data": {
    "deviceEventSeq": 42,
    "senderDeviceId": "<originating session deviceId>",
    "ciphertext": "<standard base64>"
  }
}
```

Drop `SyncedAt` / `EventType` / `CreatedAt` on the wire, same as
archive drops `ArchivedAt`.

`Persist` / `Emit` signatures stay:

```go
func (s *Service) Persist(ctx context.Context, in chatfolder.ChatFolderSyncDispatchInput) (Persisted, error)
func (s *Service) Emit(ctx context.Context, p Persisted)
```

Copy persist tests and handler-adjacent dispatcher tests; rename
and assert `event_type == "chat:folder:sync"` and wire
`event == "chat:folder:sync"`.

### Task 4 — Handler

`internal/interfaces/socketio/handler/directchat/chatfoldersync/`

Clone `archivechatsync/handler.go`. The success body **must** be:

```go
	persisted, err := h.persist.Persist(ctx, chatfolder.ChatFolderSyncDispatchInput{
		UserID:              session.UserID,
		OriginatingDeviceID: session.DeviceID,
		Ciphertexts:         payload,
	})
	if err != nil {
		return fmt.Errorf("chat-folder-sync: persist: %w", err)
	}

	ackErr := h.dispatch.EmitLocal(
		ctx,
		socketID,
		response.Success(event.ChatFolderSyncAck, chatfolder.ChatFolderSyncAckPayload{}),
	)
	h.persist.Emit(ctx, persisted)

	if ackErr != nil {
		return fmt.Errorf("chat-folder-sync: emit ack: %w", ackErr)
	}
	return nil
```

`Event()` returns `event.ChatFolderSync`. Decode is the same
top-level-array decode. Validation failure / bad decode →
`BAD_REQUEST`, return nil.

Copy `handler_test.go` and keep the **append → ack → emit**
order assertion.

### Task 5 — Wire + providers (**`make wire`**)

`cmd/gateway/wire.go`: import + `NewService` for
`chatfoldersync` and `chatfoldersyncpersist` +
`chatfoldersynchandler.NewHandler` next to archive.

`cmd/gateway/providers.go`:

- `provideRegistrars`: new param + include in the slice (next to
  `acs`).
- Rate-limit map: `event.ChatFolderSync: mutate`.
- Lane map: `event.ChatFolderSync: lanes.ChatPin`.
- `provideWireTransformerRegistry`:
  `chatfoldersyncsvc.WireMappings()`.

```bash
make wire
```

`cmd/gateway/ratelimit_registry_test.go`: add
`&chatfoldersynchandler.Handler{}`.

`cmd/gateway/socket_lanes_test.go`:
`LaneFor(event.ChatFolderSync) == lanes.ChatPin`.

### Task 6 — Docs

Inbound count **58 → 59**.

**`docs/REST_API.md`**

- TOC / “all N inbound” → 59.
- §5: new row after `ARCHIVE_CHAT_SYNC`:
  `chat:folder:sync` | Multi-device sync | chat |
  `chat:folder:sync:ack`.
- §6.7 table: same row as pin/archive — top-level array
  `[1..2]{ deviceId, ciphertext }` → ack `{}` → push
  `chat:folder:sync` to own other devices.
- §8 replayable list: add `chat:folder:sync`.

**`docs/frontend-socket-events.md`**

- Catalog + §14 inbound index: add `chat:folder:sync`.
- Short client note: emit a 1..2 array; ack `{}`; listen for
  `chat:folder:sync` on other devices (and in
  `DEVICE_EVENT_BATCH`); decrypt `ciphertext` locally; use
  `senderDeviceId` to ignore your own device; dedupe /
  last-write via `deviceEventSeq`. Never send title / chatId
  in plaintext.

**`docs/ARCHITECTURE.md`** — if pin/archive appear in the
event table, add the same shape row for `chat:folder:sync`.

**`docs/group-events/00-overview.md`** — one sentence only:
folder lists are `chat:folder:sync` (personal, encrypted), not
a group inbound.

### Task 7 — Do not

- Change pin / archive packages except if a shared comment
  must mention the new twin.
- Put folder CRUD on GMS.
- `gofmt` unrelated dirty files under `cmd/gateway/` beyond
  the files this phase edits.

---

## 3. Verify

```bash
make wire
go build ./...
go vet ./...
go test ./internal/domain/chat/chatfolder/ \
         ./internal/application/service/chatfoldersync/ \
         ./internal/application/service/chatfoldersyncpersist/ \
         ./internal/interfaces/socketio/handler/directchat/chatfoldersync/ \
         ./internal/domain/deviceevent/ \
         ./cmd/gateway/ \
         -count=1
go test ./...
gofmt -l internal/domain/chat/chatfolder/ \
         internal/domain/deviceevent/types.go \
         internal/domain/deviceevent/types_test.go \
         internal/domain/event/events.go \
         internal/application/service/chatfoldersync/ \
         internal/application/service/chatfoldersyncpersist/ \
         internal/interfaces/socketio/handler/directchat/chatfoldersync/ \
         cmd/gateway/providers.go \
         cmd/gateway/wire.go \
         cmd/gateway/wire_gen.go
```

`wire_gen.go` must include the new handler.

---

## 4. Done when

- Inbound `chat:folder:sync` accepts a 1..2 top-level array of
  `{deviceId, ciphertext}`.
- Success path is `Persist` → `EmitLocal(ack {})` →
  `h.persist.Emit(ctx, persisted)`.
- Companions get `chat:folder:sync` with
  `{deviceEventSeq, senderDeviceId, ciphertext}`.
- Originating device is not a persist/emit target.
- Rows are in DeviceEventStore (`event_type` `chat:folder:sync`)
  and replay through the same transformer.
- Empty / invalid / >2 → `BAD_REQUEST`; persist fail →
  `INTERNAL_SERVER_ERROR` and no ack.
- Inbound is 59. `make wire` / `build` / `vet` / `test` clean.
