# Local patches to github.com/zishang520/socket.io/v2 v2.5.0

This directory is an exact copy of `github.com/zishang520/socket.io/v2@v2.5.0`
(module cache, `go.sum` `h1:+KdZLbl4wWVzyI84RG+h21t8OY4ifz/Oo6qwgt9zHl8=`),
wired in through `replace` in the gateway's `go.mod`. Every changed line is
marked `// PATCH(ordered-lanes)`. Everything else is untouched.

Why: upstream runs every inbound packet on its own goroutine
(`socket/client.go`, `go socket._onpacket(packet)`) and every listener on
another one (`socket/socket.go`, `dispatch`). Events from one socket therefore
run their middleware and listeners concurrently and in arbitrary order. The
gateway needs per-socket FIFO lanes (see `docs/socket-ordering.md`). The only
point where packet order is still known is `Client.ondecoded`, which runs on the
connection's single reader goroutine, and no public hook exists there.

## Hunks

| # | File | Change | Reason |
|---|---|---|---|
| 1 | `socket/client.go`, `ondecoded` | Before `go socket._onpacket(packet)`: for `EVENT` / `BINARY_EVENT`, `if socket.routeEvent(packet) { return }`. | Hands events to the gateway's lane admission synchronously, in packet order. CONNECT, DISCONNECT, ACK and BINARY_ACK keep the upstream path. |
| 2 | `socket/socket.go`, `Socket` struct | New field `eventRouter atomic.Pointer[EventRouter]`. | Per-socket opt-in. |
| 3 | `socket/socket.go`, end of file | New `EventRouter` type, `(*Socket).SetEventRouter`, `(*Socket).routeEvent`, `(*Socket).RunEvent`. | `routeEvent` builds the event args exactly as `onevent` does (ack callback last). `RunEvent` is `onevent` + `dispatch` with the listener called synchronously, so the lane worker owns concurrency and knows when the event is done. |

## Default behaviour is unchanged

With no router set (`SetEventRouter` never called, or called with `nil`),
`routeEvent` returns `false` and every upstream line runs as before, including
both goroutines. `onevent`, `dispatch` and `_onpacket` are not modified. This is
how `socketio.lanes.enabled=false` restores the original behaviour exactly.

## Verifying the copy

From the repository root, compare this directory with the upstream module
(`go mod download` checks it against `go.sum`):

```
go mod download github.com/zishang520/socket.io/v2@v2.5.0
diff -rq -x PATCHES.md "$(go env GOMODCACHE)/github.com/zishang520/socket.io/v2@v2.5.0" third_party/socket.io
```

Expected output, exit status 1: only the two patched files differ.

```
Files <GOMODCACHE>/github.com/zishang520/socket.io/v2@v2.5.0/socket/client.go and third_party/socket.io/socket/client.go differ
Files <GOMODCACHE>/github.com/zishang520/socket.io/v2@v2.5.0/socket/socket.go and third_party/socket.io/socket/socket.go differ
```

Any other line (a differing file or an `Only in ...` entry) means the copy is
no longer pristine. Use `diff -ru` instead of `diff -rq` to see the hunks; each
one carries `PATCH(ordered-lanes)`.

## Rebasing on a new upstream version

1. Copy the new version over this directory (keep this file).
2. Re-apply the three hunks above (search for `PATCH(ordered-lanes)` in the old copy).
3. Check that `onevent` and `dispatch` still match the bodies duplicated in
   `routeEvent` / `RunEvent`. If upstream changed them, mirror the change.
4. Bump the `require` version in the gateway's `go.mod`, then run
   `go test -race ./...` (lane integration tests live in
   `internal/interfaces/socketio/handler`), and update the version in the
   commands under "Verifying the copy".
