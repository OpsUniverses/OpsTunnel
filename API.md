# API Reference

Base URL: `http://localhost:9876`

## Authentication

Requests to `/api/v1/*` require authentication when enabled.

**Session cookie** (browser): Sign in via `POST /api/v1/auth/login` — the server sets an `HttpOnly` session cookie.

**Bearer token** (scripts/API): Pass the `Authorization: Bearer <token>` header. The token is configured via `TUNNEL_TOKEN` env var or `--token` flag.

When neither `TUNNEL_ADMIN_PASSWORD` nor `TUNNEL_TOKEN` is set, all endpoints are accessible without authentication.

## Endpoints

```
GET    /healthz                              Health check
GET    /ws                                   WebSocket event stream
POST   /api/v1/ws-ticket                     One-use WebSocket ticket (Bearer authentication)

/api/v1/auth:
  POST   /login                              Sign in (returns session cookie)
  POST   /logout                             Sign out (clears session)
  GET    /check                              Check auth status

/api/v1/ssh-connections:
  GET    /                                   List all SSH connections
  POST   /                                   Create SSH connection
  POST   /test                               Test connection without saving
  GET    /{id}                               Get SSH connection
  PUT    /{id}                               Replace SSH connection
  PATCH  /{id}                               Partial update SSH connection
  DELETE /{id}                               Delete SSH connection
  POST   /{id}/test                          Test saved connection
  POST   /{id}/reveal                        Reveal stored credentials

/api/v1/host-keys:
  GET    /                                   List trusted host keys + fingerprints
  PUT    /                                   Trust a pending host key {hostPort, fingerprint}
  DELETE /?hostPort=<host:port>              Revoke a trusted host key

/api/v1/tunnels:
  GET    /                                   List all tunnels
  POST   /                                   Create tunnel
  GET    /{id}                               Get tunnel
  PUT    /{id}                               Replace tunnel
  PATCH  /{id}                               Partial update tunnel
  DELETE /{id}                               Delete tunnel
  POST   /{id}/start                         Start tunnel
  POST   /{id}/stop                          Stop tunnel
  POST   /{id}/restart                       Restart tunnel
  GET    /{id}/status                        Get tunnel status
  GET    /{id}/logs                          Persisted tunnel logs, cursor/time/level filters

/api/v1:
  GET    /settings                           Get settings
  PATCH  /settings                           Update settings
  GET    /version                            Get version info
  GET    /traffic/realtime                   Real-time traffic samples
  GET    /traffic/history?range=24h&step=5m  Historical traffic data
  GET    /stats                              Global statistics
```

## Tunnel Logs

`GET /api/v1/tunnels/{id}/logs` returns persisted runtime events from `data/logs.db`. Records are retained for 7 days, up to 100,000 globally. Per-connection CONNECT traces use `debug`; the persisted severity threshold follows Settings → Log level.

| Parameter | Meaning |
|---|---|
| `limit` | Page size, 1–500, default 200 |
| `before` | Exclusive log ID; fetch the preceding page |
| `after` | Exclusive log ID; fetch the following page; `0` starts at the beginning |
| `level` | Exact `debug`, `info`, `warn`, or `error`; omit for all persisted levels |
| `from`, `to` | RFC3339 timestamps; half-open range `[from, to)` |

`before` and `after` are mutually exclusive. Invalid cursors, limits, severities or time ranges return 400. A missing tunnel returns 404. Storage unavailable/read errors return non-2xx responses, not empty history.

The response uses `{ "data": { "entries": [], "hasMore": false, "nextBefore": null, "nextAfter": null, "cursor": "0", "status": { "available": true, "dropped": 0 } } }`. Entries are ordered by ascending `logId`, including preceding-page responses. JSON log IDs and cursors are decimal **strings**, not JavaScript numbers. `hasMore` refers to the requested direction.

Each record contains `logId`, `ts`, `tunnelId`, `type`, `level`, `message`, and optional sanitized `fields`. Live WebSocket events carry the same `logId` and timestamp, allowing deduplication against historical results.

For reconnect recovery, request `after` using the last **confirmed HTTP cursor**, not the largest live ID. When `hasMore` is true, continue with `nextAfter`; once exhausted, save `cursor` as the confirmed boundary. The server settles queued writes before answering. Loading an older page does not rewind the reconnect cursor.

Writes are asynchronous and bounded. Queue overflow and write failures can drop records; `status` reports persistence availability and cumulative dropped records for the current process. Normal shutdown drains the queue; a forced exit can lose uncommitted records. These are diagnostic logs, not a zero-loss audit trail. Deleting expired records reuses bbolt space but does not automatically shrink `logs.db` on disk.

## WebSocket Authentication

`GET /ws` requires authentication when WebAuth or a Bearer token is configured. WebAuth clients send the existing session cookie; non-browser clients can use an `Authorization: Bearer <token>` header. With authentication disabled, Desktop/local server connections remain open.

Browsers using a Bearer token first call `POST /api/v1/ws-ticket` with the Authorization header. The response contains `ticket` and `expiresAt`; the ticket expires after 30 seconds and is consumed once. Connect with WebSocket subprotocols `["ops-tunnel", "ticket.<ticket>"]`. Only `ops-tunnel` is negotiated. Do not put tickets or long-lived tokens in URL query strings; use HTTPS/WSS outside loopback.

Unauthorized upgrades and untrusted browser origins are rejected before subscription. Server shutdown closes existing sockets and refuses new requests before tunnel logs are drained.

On connection and whenever log persistence health changes, `/ws` sends a nonpersisted `core.health` event with `fields.logPersistence` containing the same status object. This lets an open log viewer report disk/write failures and dropped records without requiring a refresh.
