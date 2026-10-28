# Phase 24 — `group:fence` sends session `deviceId` to GMS

## 0. What this phase is

GMS Phase 26 added `device_id` on `GetGroupFenceRequest`. When set,
GMS upserts that device after the membership check and the fence
ack's `deviceHash` includes it. Mobile never emits
`group:devices:register` (web-only). This phase is the gateway
half: pass **session `deviceId`** on the existing fence RPC.

Do **not** call `RegisterGroupDevice` from the fence handler
(second RPC, stale `deviceHash` on the first ack).

**GMS Phase 26 must be implemented first.** Copy the proto field
from GMS after that lands.

Inbound event and JSON stay `{ groupId }` only. Count unchanged.

### Not in this phase

- Removing the web gate on `group:devices:register`
- Send / edit / list registering devices
- `make wire`
- New inbound / outbound event

---

## 1. Closed decisions

1. Socket payload is still `{ groupId }`. Never take `deviceId`
   from the client JSON.
2. Session must have `userId` **and** `deviceId` (same as send).
   Missing device → `INTERNAL_SERVER_ERROR`, no GMS call.
3. Adapter requires non-empty `deviceID` (like `UserID`).
4. All platforms (web and mobile) send `deviceId` on fence.
5. Web `group:devices:register` stays as-is (redundant upsert).

---

## 2. Task list

### Task 1 — Proto copy + `make proto`

`proto/group_messaging/v1/group_messaging.proto` — keep the
gateway header / `go_package`. Add field 3 **verbatim** from GMS:

```proto
message GetGroupFenceRequest {
  string group_id  = 1;
  string user_id   = 2; // caller; must be an active member
  // Session device. When set, upserted into group_devices after
  // the membership check. Empty = read-only (no write).
  string device_id = 3;
}
```

```bash
make proto
```

### Task 2 — Port + adapter

`internal/application/port/group_messaging_client.go`:

```go
GetGroupFence(ctx context.Context, groupID, userID, deviceID string) (groupmessaging.RosterFence, error)
```

`internal/infrastructure/grpc/client/group_messaging/client.go`
`GetGroupFence`: require `deviceID`; set `DeviceId: deviceID` on
the proto request.

Update any compile-broken fake/stub of the port.

### Task 3 — Usecase + handler

`getgroupfence.UseCase.Execute(ctx, userID, deviceID, groupID)`
→ `s.gms.GetGroupFence(ctx, groupID, userID, deviceID)`.

Handler:

- Treat missing `session.DeviceID` like missing `userId`
  (`INTERNAL_SERVER_ERROR`).
- `h.uc.Execute(ctx, session.UserID, session.DeviceID, groupID)`.
- Decode / `{groupId}` / `group:notfound` / ack shape unchanged.
- Do **not** call `RegisterGroupDevice`.

Package comments: fence is a member read **and** an upsert of
this session device; `deviceHash` on the ack includes it.

### Task 4 — Docs

**`docs/group-events/02-group-fence.md`**
- Fence also registers this session device (web and mobile).
- Ack `deviceHash` includes you; if it changed vs cache →
  `group:devices:get` as today.
- Mobile still must **not** emit `group:devices:register`.

**`docs/group-events/00-overview.md`** / **`03-group-devices-register.md`**
- One line: mobile (and web) land in `group_devices` via
  `group:fence`; register remains web-only explicit upsert.

**`docs/REST_API.md`** and **`docs/frontend-socket-events.md`**
and **`docs/ARCHITECTURE.md`** fence rows: session `userId` +
`deviceId` on the GMS call; inbound JSON still `{ groupId }` only.

Do not add an inbound event. Do not add §14 rows.

### Task 5 — Do not

- `cmd/gateway/` providers / `make wire`
- Change send / register / get-devices handlers
- `gofmt` unrelated dirty `cmd/gateway/` files

---

## 3. Verify

```bash
go build ./...
go vet ./...
go test ./internal/application/usecase/getgroupfence/ \
         ./internal/interfaces/socketio/handler/groupchat/getgroupfence/ \
         ./internal/infrastructure/grpc/client/group_messaging/ \
         -count=1
go test ./...
gofmt -l proto/group_messaging/v1/group_messaging.proto \
         internal/application/port/group_messaging_client.go \
         internal/infrastructure/grpc/client/group_messaging/client.go \
         internal/application/usecase/getgroupfence/usecase.go \
         internal/interfaces/socketio/handler/groupchat/getgroupfence/handler.go
```

`git diff cmd/gateway/wire_gen.go` must be empty.

---

## 4. Done when

- Generated `GetGroupFenceRequest` has `device_id = 3`.
- Fence handler sends `session.DeviceID`; JSON still `{ groupId }`.
- No second `RegisterGroupDevice` call.
- Missing session device does not hit GMS.
- Inbound count unchanged.
- `build` / `vet` / `test` clean.
