# Directed Routing — Cutover Migration Map

Every emit/room/route call site classified against the frozen routing API
(`Router.Route(recipients: user/device)`, `LocalSocketDispatcher.EmitLocal(socketID)`,
`Register`/`Deregister`, `Heartbeat.TouchSession`). **RESOLVED items** at the
bottom did not map cleanly onto the frozen Route API when first surveyed;
each has since been decided by the product owner — see
`docs/directed-routing-handoff-to-cursor.md` §1 for the full rationale and
exact mechanical detail per site. This map is now decision-free and ready to
implement against.

## Legend
- **→ Route(user)**: `Router.Route` with `Recipient{UserID}` (all the user's sessions).
- **→ Route(user,device)**: `Recipient{UserID, DeviceID}` (that device's sessions).
- **→ Local**: `LocalSocketDispatcher.EmitLocal(socketID)` — the socketId is the
  connecting/originating socket, always on this node (an ACK/response).
- **→ Register/Deregister/Touch**: lifecycle.
- **→ delete**: dead once rooms are gone.

## Lifecycle (interfaces/socketio)
| Site | Now | Becomes |
|---|---|---|
| `hello.OnConnect` (`hello/hello.go`) — builds session, `store.Set`, joins UserPersonal+UserDevice+DeviceRoom | room joins | **→ Register** (registry is the membership; drop all 3 room joins) |
| disconnect hook (`handler/registrar.go`) → `disconnect.Handle` leaves rooms + `store.Delete` | room leaves + DeviceOffline | **→ Deregister** (drop room leaves; keep session-store delete + gRPC side effects) |
| `HeartbeatHandler` → `heartbeat.UseCase.Handle` | (gRPC heartbeat) | **+ Heartbeat.TouchSession(session)** |
| `CHAT_JOIN` / `CHAT_LEAVE` usecases — `rooms.Join/Leave(DirectChat(chatID,user))` | room membership | **→ delete room join/leave** (DirectChat rooms are **never emitted to**; typing uses UserPersonal). Keep the ACK (**→ Local**). |

## Clean maps — request/response ACKs (all → Local)
All `EmitToSocket(socketID, …)` where `socketID` is the originating socket:
`socketerror/responder.go`, `identify.go`, `chatjoin`, `heartbeat`,
`userpresenceupdate` (`usecase.go:82`), `devicesync` (local connecting socket),
`getmydevices`, `getmyfulldevices`, `getuserdevices`, `pinchatsync`,
`archivechatsync`, `directmessagesend` (ack), `editdirectmessage` (ack),
`directmessagedeliveredack`, `directmessageseenack`,
`directmessageclearsync`, `directmessagedeletechatsync`,
`directmessagedeleteforeveryonesync`, `directmessagedeleteformesync`,
all `syncdevicebootstrap*` + `syncdevicerequestbootstrap` acks, and the
per-socket **ACKs** in every call handler (`call*` `CALL_*_ACK`). **→ Local.**

## Clean maps — user-addressed fan-out (→ Route(user))
| Site | Target today | Becomes |
|---|---|---|
| `typingbroadcaster/service.go:133` | `EmitToRooms(UserPersonal(u) …)` for a user list | **→ Route(user)** per user (no except needed — sender not in list) |
| `messaging/useraccountsettings` | UserPersonal rooms | **→ Route(user)** |
| `messaging/userblockingevents` (2) | UserPersonal rooms | **→ Route(user)** |
| `messaging/usercontactsupdated` | UserPersonal rooms | **→ device-event substrate `DispatchToDevices` via `usersynccontacts` (user's other devices, excluding `deviceId`; per-device `device_seq`, persisted, replayed)** |
| `messaging/userprofilepictureevents` (2) | UserPersonal rooms | **→ Route(user)** |
| `messaging/groupchatevents` (`:137,:169,178`) | UserPersonal rooms of member list | **→ Route(user)** per member |
| `messaging/groupmembershipchanged` `emitToUserPersonalRooms` (3) | UserPersonal rooms | **→ Route(user)** |
| `callstart:209` CallIncoming | `UserPersonal(CalleeID)` | **→ Route(user=callee)** |
| `callaccept:181` CallAccepted | `UserPersonal(CallerID)` | **→ Route(user=caller)** |
| `callreject:159` CallRejected | `UserPersonal(CallerID)` | **→ Route(user=caller)** |

## Clean maps — device-addressed fan-out (→ Route(user,device))
| Site | Target | Becomes |
|---|---|---|
| `eventdispatcher/dispatcher.go` (DM + device-event substrate) | `DeviceEventEmitter.EmitToRoom(DeviceRoom(deviceID))` with `DeviceUserIDs[deviceID]=userID` | **→ Route(user,device)** — userID is available in `DeviceUserIDs` |
| `devicemessage/service.go` | DeviceRoom | **→ Route(user,device)** |
| `messaging/userdeviceschanged`, `usersessionslogoutrequested`, `keybundleopklow` (DeviceEventEmitter) | DeviceRoom | **→ Route(user,device)** (each has the owning userID) |
| `syncdevicebootstrapbatch`, `syncdevicerequestbootstrap` (EmitToRooms of device rooms) | UserDevice/DeviceRoom | **→ Route(user,device)** |

## Infra to delete
- `internal/infrastructure/socketio/adapter/` (Redis adapter) — **deleted** (step 5).
- `socketio.NewServer` adapter arg → pass `nil` (in-memory, local-only) — **done** (step 5).
- Real `socketio.Emitter`, `DeviceEventEmitter`, `RoomJoiner` adapters — **deleted** (step 5).
- **Known exception (step 5 / handoff §1.2 option a):** `port.Emitter` and `port.RoomJoiner` interfaces remain, implemented only by `internal/infrastructure/socketio/deferrednoop` (`DeferredNoopEmitter` / `DeferredNoopRoomJoiner`). These are wired exclusively into the four step-4 deferred TODO(routing) consumers (`userpresence`, `callproduce`, `callleaved`, `calljoin`) whose call sites stay commented out. Every stub method logs a warn if invoked. This is **not** the real Socket.IO adapter — the Redis adapter and real Emitter/RoomJoiner are gone. When those TODOs are fixed, delete the stubs and the port interfaces with them.
- `room.DirectChat`, `room.GroupChat`, `room.UserPersonal`, `room.UserDevice`, `deviceevent.DeviceRoom` builders — **delete** after cutover (recipients are now user/device, not room names). Keep `room.Call` until media-room TODOs are migrated (§1.1).
- `MissReporter` — **implemented** (step 6): `missreporter.KafkaReporter` publishes each `DeliveryMiss` to `message.delivery.miss`. `LogReporter` remains as nil-publisher / publish-failure fallback.

---

## RESOLVED — three areas that initially did not map onto the frozen Route API

### 1. Call **media-room** signaling (WebRTC fan-out to participants) — DEFER, comment + TODO
- `callproduce/handler.go:199` — `EmitToRoomExcept(room.Call(callRoomID), producerSocket, CallNewProducer)` — "**all call participants EXCEPT the producer socket**".
- `callleaved/handler.go:205` — `EmitToRoom(room.Call(callRoomID), CallEnded)` — "**all call participants**".
- `calljoin/handler.go:195`, `callleaved/handler.go:214,219` — `rooms.Join/EvictAll/Leave(room.Call(...))` — **call-room membership**.
- **Why it doesn't map:** delivery is by *call-room membership*, not user/device, and one case needs *except-a-socket*. The frozen `Route(recipients)` has neither a room-membership input nor an except-socket option.
- **Note:** call membership *is* resolvable — `callstate` service holds `call:members:{roomID}` in Redis, so a proper fix (resolve members → `[]Recipient{user,device}`, deliver-to-all-incl-producer since the client can ignore its own `CALL_NEW_PRODUCER`) is possible without touching the frozen Router. That fix is just not being done in this cutover.
- **Resolved:** calls are not live in production / not currently a concern — **disable, don't solve**. Comment out the four call sites above and leave `// TODO(routing): call media-room signaling not migrated — call:members resolve → Route(user,device), deliver-to-all-incl-producer` at each. Leave the per-socket `CALL_*_ACK`s untouched (→ Local, unaffected). Keep `room.Call` builders; real `RoomJoiner`/`Emitter` adapters were deleted in step 5 and replaced by `deferrednoop` stubs for these deferred sites (see §Infra to delete). Full mechanical detail: `docs/directed-routing-handoff-to-cursor.md` §1.1.

### 2. **Presence** subscriber fan-out (reserved / out-of-scope, but wired to the Emitter) — DEFER, comment + TODO
- `messaging/userpresence/handler.go` — resolves `Subscribers(userID) → []socketID` and `EmitToSocket` each; those socketIds may live on **other nodes** (socket-addressed cross-node).
- **Why it doesn't map:** this is the **reserved Presence feature**, yet it depends on `port.Emitter`, which the cutover deletes. The router has **no socket-addressed cross-node entry** (it routes by user/device), so there's no drop-in home for a `[]socketID`-addressed fan-out.
- **Resolved:** same treatment as calls — comment out the `Subscribers(userID) → []socketID` + `EmitToSocket` fan-out, leave a `// TODO(routing): ...` marker, not solved in this cutover.
- **DI caveat:** once §1's call sites are also commented out, this handler becomes the *only* remaining consumer of `port.Emitter`. Before deleting `Emitter`/`RoomJoiner` (see Infra to delete, below), grep for every remaining reference (should be only presence + call sites) and either (a) stub a minimal local no-op `Emitter` just for these TODO'd areas so `Emitter` as a full port+adapter is still deleted, or (b) leave the real `Emitter`/adapter wired only for these consumers and say so explicitly (contradicts "adapter fully gone" — call it out, don't let it happen silently). Full detail: `docs/directed-routing-handoff-to-cursor.md` §1.2.
- **Resolved (step 5):** **(a)** — see §Infra to delete known exception (`deferrednoop` stubs).

### 3. **Group-chat room** broadcasts with no joiner — DELETE
- `messaging/groupmembershipchanged/handler.go:94,114` — `EmitToRooms([]string{room.GroupChat(groupID)})`.
- **Why it was flagged:** **no code joins `GroupChat` rooms** anywhere (`RoomJoiner.Join` is only called for connect-time personal/device rooms and for `Call` rooms). So these two emits currently reach whoever is in the group room — but nobody joins it.
- **Resolved:** not needed, delete. **Before deleting:** run a repo-wide grep (not just previously-reviewed files) for `room.GroupChat(` and any `rooms.Join`/`rooms.Leave` call passing a `GroupChat` room, to confirm nothing else joins or reads it — a cheap sanity check, not a re-opening of the decision. If confirmed dead (expected): delete the two `EmitToRooms([]string{room.GroupChat(groupID)})` calls at `:94` and `:114` outright, no TODO needed. If grep turns up a live joiner somewhere unreviewed: stop and report back before deleting.

---

## Execution order (now decision-free)
Rewire lifecycle + all clean call sites (above) → apply the three RESOLVED
outcomes (comment+TODO ×2, delete ×1) → implement `MissReporter` → delete the
Redis adapter + rooms + Emitter/RoomJoiner (respecting the presence DI caveat
in §2) → ✅ `ROUTING_*` config + validation in `Load()` (step 7); wire regen
attempted via option-2 `routingSet` — **failed** (same hand-wired blocker
family: `*ratelimit.Service` + `bool`, plus JWT `string` / Auth `Duration`;
hand-edited `wire_gen.go` kept; option 3 out of scope) →
run `go build ./...`, `go vet ./...`, `go test -race ./...`, and the
`-tags=integration` suite, and report actual output. Full staged plan with
ordering rationale: `docs/directed-routing-handoff-to-cursor.md` §3.
