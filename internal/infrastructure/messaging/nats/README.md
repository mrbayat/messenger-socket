# NATS infrastructure adapter

Core NATS publisher + SubjectHandler consumer runner for the gateway.
Lives in the infrastructure layer; application code depends only on
`port.Publisher` / `port.SubjectHandler` and subject strings from
config (`NATS_SUBJECT_*`).

## Required environment variables

| Variable | Required | Default | Notes |
|----------|----------|---------|-------|
| `NATS_URL` | yes | — | Comma-separated server URLs |
| `NATS_CLIENT_NAME` | yes | `socket-gateway` | Connection name |
| `NATS_USER` / `NATS_PASSWORD` | no | empty | Both set or both empty |
| `NATS_TOKEN` | no | empty | Alternative to user/password (not both) |
| `NATS_CONNECT_TIMEOUT_SEC` | no | `10` | Dial timeout |
| `NATS_RECONNECT_WAIT_SEC` | no | `2` | Delay between reconnect attempts |
| `NATS_MAX_RECONNECTS` | no | `-1` | `-1` = infinite |
| `NATS_PING_INTERVAL_SEC` | no | `20` | Client ping interval |
| `NATS_CONSUMER_QUEUE_GROUP` | yes | `socket-gateway` | Shared queue group for SubjectHandlers |
| `NATS_SUBJECT_DEVICE_HEARTBEAT` | yes | `presence.device.heartbeat` | HEARTBEAT → presence |
| `NATS_SUBJECT_DEVICE_ONLINE` | yes | `presence.device.online` | IDENTIFY → presence |
| `NATS_SUBJECT_DEVICE_OFFLINE` | yes | `presence.device.offline` | disconnect → presence |
| `NATS_SUBJECT_USER_PRESENCE` | yes | `presence.user` | presence service → PRESENCE_UPDATE fan-out |
| `NATS_MEDIA_EVENT_SUBJECT` | yes | `media.events.>` | Media Service lifecycle events → log |

Copy the NATS block from `.env.example` into your local `.env`.

## Local NATS server (Docker)

```bash
docker run --rm -p 4222:4222 -p 8222:8222 nats:2.10 -m 8222
```

## Usage from an application use case

Inject `port.Publisher` — never import this package from application code:

```go
err := publisher.Publish(ctx, subject, payload)
```

Current publishers: HEARTBEAT, IDENTIFY (device-online), disconnect (device-offline).

Current consumers (SubjectHandler via ConsumerRunner): user-presence (`presence.user`), media events (`media.events.>`).
