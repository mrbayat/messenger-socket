# Directed Routing — Handoff to Cursor

**Purpose of this file:** bridge context from Claude Code to Cursor. All 5 files (this one + the four source docs: `directed-routing-design.md`, `directed-routing-review-round-2.md`, `directed-routing-phase6-review.md`, `directed-routing-cutover-migration-map.md`) live in the repo's `docs/` folder — reference them as `docs/<name>.md` in prompts and instructions.

---

## 0. Where things stand

| Stage | Status |
|---|---|
| Phase 1–4: Design (scope, schema, invariants, use cases) | ✅ Approved |
| Review Round 2: Lua scripts (register/deregister/reap), session-keyed model | ✅ Approved |
| Phase 5: Implementation (39 Go files, 4 rings — domain/application/infrastructure/config) | ✅ Done, `go test -race` green, integration suite green against real Dragonfly |
| Phase 6: Self-challenge review against reliability invariants | ✅ Done, verdict: production quality, correctness core proven |
| Cutover migration map: every emit/room call site classified | ✅ Done, 3 items flagged STOP (resolved in §1) |
| Cutover execution in `cmd/gateway` | ✅ **Done** — steps 0–8 complete; live two-node + Dragonfly gate green |

**Do not re-derive any of the above.** The routing subsystem and cutover rewiring are finished and verified. Remaining work is the intentionally deferred follow-ups in §5 (not cutover blockers).

**Frozen API — do not modify without explicit sign-off:**
- `Router.Route(ctx, OutboundMessage{MessageID, Payload, Recipients})` — recipients are `user` or `user+device`, never socketId, never room.
- `LocalSocketDispatcher.EmitLocal(socketID)` — local ACK/response emit only.
- `Register` / `Deregister` (connect/disconnect lifecycle).
- `Heartbeat.TouchSession(session)`.

---

## 1. Architecture decisions — RESOLVED (confirmed by product owner)

These came from the migration map's STOP section. All three are now decided. **Step 0 of the execution plan (§3) is to update the source docs to reflect these before any code is touched** — do not let the STOP section in `directed-routing-cutover-migration-map.md` stay stale.

### 1.1 Call media-room signaling (`callproduce`, `callleaved`, `calljoin`) — DEFER, comment + TODO
**Confirmed:** calls are not live in production / not currently a concern. Disable, don't solve.

- Comment out the `EmitToRoomExcept`/`EmitToRoom` calls in `callproduce/handler.go:199`, `callleaved/handler.go:205`, and the `rooms.Join/EvictAll/Leave(room.Call(...))` calls in `calljoin/handler.go:195`, `callleaved/handler.go:214,219`.
- Leave the per-socket ACKs (`CALL_*_ACK` → `Local`) untouched — those are unaffected and still map cleanly.
- Add `// TODO(routing): call media-room signaling not migrated — call:members resolve → Route(user,device), deliver-to-all-incl-producer (see directed-routing-cutover-migration-map.md §STOP-1)` at each site, with a tracking issue reference if one exists.
- **Do not delete** `room.Call` builders yet — the follow-up media-room fix still needs the name helper. Real `RoomJoiner`/`Emitter` adapters were deleted in step 5; the four deferred sites keep compiling via `deferrednoop` stubs (see §1.2).

### 1.2 Presence subscriber fan-out (`messaging/userpresence`) — DEFER, comment + TODO, with a DI caveat
**Confirmed:** treat the same as calls — comment out, TODO, not solved in this cutover.

- Comment out the `Subscribers(userID) → []socketID` + `EmitToSocket` fan-out in `messaging/userpresence/handler.go`.
- **DI caveat (this is the part that isn't a free comment-out):** this handler is the *only* remaining consumer of `port.Emitter` once §1.1's call sites are also commented out — if nothing else references it, `Emitter`'s wire binding becomes dead and will fail to compile once the constructor/provider is removed elsewhere, or silently stay wired for no reason if left in. Before deleting `Emitter`/`RoomJoiner` in step 5 of §3, grep for every remaining reference (should be only these presence + call sites) and either (a) stub a minimal local no-op `Emitter` just for these two TODO'd areas so `Emitter` as a full port+adapter is still deleted, or (b) leave the real `Emitter`/adapter wired only for these two consumers and say so explicitly in the doc (contradicts "adapter fully gone" — call it out, don't let it happen silently).
- Add the same `// TODO(routing): ...` comment style as §1.1.
- **Resolved (step 5):** chose **(a)**. Real Redis Socket.IO adapter + `socketio.Emitter` + `RoomJoiner` + `DeviceEventEmitter` deleted. The four deferred consumers (`userpresence`, `callproduce`, `callleaved`, `calljoin`) inject `deferrednoop.DeferredNoopEmitter` / `DeferredNoopRoomJoiner` only — warn-on-invoke stubs tied to the step-4 `TODO(routing)` markers. See `docs/directed-routing-cutover-migration-map.md` §Infra to delete.

### 1.3 `GroupChat` room broadcasts (`groupmembershipchanged/handler.go:94,114`) — DELETE
**Confirmed:** not needed, remove.

- **Before deleting:** run a repo-wide grep (not just previously-reviewed files) for `room.GroupChat(` and any `rooms.Join`/`rooms.Leave` call passing a `GroupChat` room, to confirm nothing else joins or reads that room. This is a cheap sanity check, not a re-opening of the decision.
- If grep confirms dead (expected): delete the two `EmitToRooms([]string{room.GroupChat(groupID)})` calls at `:94` and `:114` outright, no TODO needed.
- If grep turns up a live joiner somewhere unreviewed: stop and report back before deleting — that would mean the original STOP analysis missed something, which changes the picture.

---

## 2. The wire blocker (resolved for cutover via facade + hand-edit; regen still broken)

`wire` cannot regenerate `cmd/gateway/wire_gen.go` on the *unchanged* graph — unrelated to this cutover. Root cause: `ratelimit.Service` and a `bool` param are hand-wired directly in `wire_gen.go`, never through a discoverable provider set. This predates the routing work. **Cutover shipped with option 2 (Dispatcher facade) + hand-edited `wire_gen.go`; option 3 remains deferred as §5(b).**

The cutover touches 63 call sites currently injecting `Emitter` / `DeviceEventEmitter` / `RoomJoiner`, all of which need to become routing dependencies in DI.

**Three options were raised, unordered:**

1. Hand-edit `wire_gen.go` directly for all 63 sites — validated only by `go build` (no live app run possible in a sandboxed environment).
2. Introduce one `Dispatcher` facade wrapping `Router` + `LocalSocketDispatcher`; each handler then swaps up to three injected deps for one. Still 63 edits, but uniform and mechanical.
3. Fix the `ratelimit` provider graph first so `wire` becomes usable again, then regenerate normally.

**Recommendation: do (2) now, defer (3) as separate follow-up tech debt.**
Rationale: (2) shrinks both the size and the *variance* of each edit — 63 nearly-identical one-line swaps instead of 63 bespoke edits, which is meaningfully lower risk under `go build`-only validation. (3) is real debt worth fixing but is unrelated scope creep under this cutover's timeline; doing it now doubles the surface area being changed at once, which cuts against the "one coherent, validated change" principle this whole project has followed. (1) alone is the highest-risk option with no offsetting benefit.

If Cursor has a live dev environment (unlike the sandboxed Claude Code session), option 1 or 3 becomes materially safer since it can actually run the app — **check this first**, it changes the calculus.

**Confirmed (2026-07-12): Cursor's environment CAN run the live app** against a real Dragonfly. This changes validation, not the base recommendation: still do (2) — the facade — first regardless, since it reduces edit variance independent of which wire path follows and costs nothing to defer. For the wire_gen.go edits themselves, this now unlocks validating option (1) with the real two-node + Dragonfly checks from §3 step 8, not just `go build` — so hand-editing the (now-uniform, facade-reduced) 63 sites is a reasonable path here rather than a last resort. Fixing the `ratelimit` provider graph (option 3) remains genuinely separate, pre-existing tech debt — worth doing at some point, still not required to unblock this cutover, and now lower-risk to tackle later precisely because live validation exists. Do not fold it into this change unless explicitly asked.

---

## 3. Execution plan for Cursor

Keep the same staged, green-checkpoint discipline used through Phase 5/6 — do not batch unrelated risk together.

0. **Docs first, no code yet.** Update `directed-routing-cutover-migration-map.md`: replace the "STOP — three areas that do NOT map onto the frozen Route API" section with the resolved outcomes from §1 above (defer+TODO for calls and presence, delete for GroupChat). This keeps the doc trail accurate for whoever reads it next and gives you a clean, decision-free spec to implement against. Do not start step 1 until this doc update is committed.
1. **Facade first:** build the `Dispatcher` facade (§2, option 2). Verify it compiles standalone with a unit test against the existing `Router`/`LocalSocketDispatcher` mocks. This is low-risk and independent of everything else — do it regardless of which wire strategy is ultimately chosen.
2. **Lifecycle rewire:** `hello.OnConnect` → `Register`; disconnect hook → `Deregister`; `HeartbeatHandler` → `Heartbeat.TouchSession`. Drop room joins/leaves per the migration map's Lifecycle table.
3. **Clean call sites, in batches by category** (per migration map): ACKs → `Local` (no-op rewiring, lowest risk, do first to build confidence); user-addressed fan-out → `Route(user)`; device-addressed fan-out → `Route(user,device)`.
4. **The 3 STOP items** (§1 above), only after explicit confirmation — implement last, since they're genuinely new logic, not mechanical swaps.
5. **Delete infra:** Redis adapter, `Emitter`/`DeviceEventEmitter`/`RoomJoiner`, room builders — only after every call site is migrated and green.
6. **`MissReporter`:** ✅ done — `missreporter.KafkaReporter` publishes each `DeliveryMiss` to `message.delivery.miss`; `LogReporter` kept as nil-publisher / publish-failure fallback.
7. **Config + wire regen:** ✅ done — `ROUTING_*` in `envKeys` + `Load()` (`setRoutingDefaults` / unmarshal) + `cfg.Validate()` → `RoutingConfig.Validate()`; `.env.example` documented; `RoutingCfg` + `routingSet` expressed in `wire.go` (option 2). Wire regen **failed** — same hand-wired blocker family as §2 (`*ratelimit.Service` + `bool`), plus sibling missing providers (`string` JWT secret, `time.Duration` auth grace). Hand-edited `wire_gen.go` remains source of truth; option 3 (ratelimit fix) still out of scope.
8. **Verify:** ✅ done — `go build`/`go vet`/`go test -race` green; Dragonfly `-tags=integration` A/B/C green (with `REDIS_PASSWORD`); live two-node gate green (ACK×3, directed `call:incoming`, reconnect no-clobber, node-kill reap). Harness notes: call wire names are `call:*` not `CALL_*`; wait for `reg:sess` before emits (Bind races early client emits).
9. **Report actual output at each step** — do not summarize or assume a step passed without showing the command output, same standard as before.

---

## 4. What to tell Cursor, verbatim, as the opening instruction

> The 5 handoff files are in `docs/`: `docs/directed-routing-design.md`, `docs/directed-routing-review-round-2.md`, `docs/directed-routing-phase6-review.md`, `docs/directed-routing-cutover-migration-map.md`, `docs/directed-routing-handoff-to-cursor.md`. Read all 5 before doing anything.
>
> The routing subsystem (Phase 5) is complete and tested — do not modify `domain/application/infrastructure/routing` without flagging why.
>
> The migration map's STOP section (3 items: call media-room signaling, presence subscriber fan-out, GroupChat room broadcasts) is resolved. Decision, in the product owner's own words: *"ابتدا سه مورد media-room و Presence و GroupChat را حل کنیم. برای حل media-room و Presence ابتدا این‌ها را comment کنیم و TODO قرار بدیم که بعدا درستش کنیم. قسمت GroupChat را هم که نیازی نداریم و حذفش کنیم."* — i.e. comment out + leave a `TODO(routing)` marker for call media-room and presence (do not implement a fix now), and delete the GroupChat room-broadcast call sites outright (not needed). Full mechanical detail for each — exact call sites, what to comment vs. what infra to leave in place, the `Emitter` DI caveat for presence, the grep-before-delete step for GroupChat — is in `docs/directed-routing-handoff-to-cursor.md` §1. Do not re-ask about these three; they're settled.
>
> Start with `docs/directed-routing-handoff-to-cursor.md` §3, step 0: update `docs/directed-routing-cutover-migration-map.md` to replace the STOP section with these resolved outcomes. Do not touch any code until that doc update is done. Then proceed mechanically through the rest of §3.
>
> Stop and report — do not guess — if you hit anything not covered by these docs, same discipline as the original wire blocker described in §2.

---

## 5. Deferred follow-ups (intentionally out of cutover scope)

Cutover is closed. Track these separately so they are not lost. No GitLab/`gh`/`glab` CLI was available in the cutover environment — create issues from this list if your tracker is elsewhere.

| ID | Title | Why deferred | Pointers |
|---|---|---|---|
| **(a)** | Call media-room + presence real implementation | Product: calls/presence not live; cutover chose comment+TODO | `TODO(routing)` in `callproduce` / `callleaved` / `calljoin` / `messaging/userpresence`; delete `internal/infrastructure/socketio/deferrednoop/` when real Route-based impl lands; keep `room.Call` builders until then |
| **(b)** | Fix ratelimit / primitive providers so `wire generate` works | Pre-existing DI debt; hand-maintained `wire_gen.go` is sufficient for cutover | §2; header on `cmd/gateway/wire_gen.go`; missing providers: `*ratelimit.Service`, `bool`, JWT `string`, Auth `time.Duration` |
| **(c)** | Post-grace-cancel context-ignoring gap | Pre-existing; noted during 3c LIFO audit — not a cutover regression | `async.Runner.Close` cancels after grace, but callers that use `context.WithoutCancel` (e.g. `eventdispatcher` deliver path) can still touch routing after cancel; shutdown order is LIFO-correct, but task code may ignore cancel |
| **(d)** | Destination-node delivery-confirmation log | Observability only; step 8 proved delivery via client recv | Add a structured log on successful `Route` local delivery / `EmitLocal` in `localdispatch` (or equivalent) so destination node logs match source ringing without relying on client-side evidence |
