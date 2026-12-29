# InfiniteDB on Render

The pod speaks the version-1 length-prefixed TCP protocol (`server` feature). A façade in
front of it — HTTP or WebSocket on Render — frames those same requests and does not embed
a second database. Bion-side readers stay outside the pod and consume the claim feed.

## What runs where

Tokio threads accept sockets and read or write frames. `handle_request` runs on the
request executor's own threads (D-EXEC). A full executor queue becomes
`ApiError::Busy { retry_hint_ms: 100 }`. The façade should retry that response. It should
not call the embedded API from an async task.

Each TCP connection is one session. It carries space grants and its own cut tokens.
A token issued to one connection is `InvalidCut` on any other.

## Authentication and exposure

Without `ServerConfig::auth`, every connection gets the grants passed to `Server::bind`,
so anyone who reaches the port has them. `bind` therefore refuses grants without tokens
on any address but loopback. On Render, set `auth` to a `TokenAuth` and have
the façade send `Hello { token }` as the first request on each connection. Until a good
`Hello`, only `Ping` is answered; a wrong token closes the connection. The pod speaks plain
TCP: keep it on Render's private network and terminate TLS at the façade.

`ServerConfig::idle_timeout` (default 300 s) closes a connection that does not finish a
request, or does not read its response, in time. A pooled façade connection should Ping
more often than that.

## Requests

| request | needs a cut token? | reply |
|---|---|---|
| `Ping` | no | `Pong` |
| `Assert`, `Tombstone` | no | `Ack` (invisible until `Commit`) |
| `Commit` | no | `Committed` |
| `Fetch`, `Incident`, `ChartCell`, `ChartBox` | no | monotone, live view |
| `SealCut` | no | opaque token for this connection |
| `Presence`, `IterateKind` | yes | absence and frame resolution |
| `Subscribe { cursor, limit }` | no | the next feed chunk, in `(session, revision)` order |
| `Fork`, `Merge` | no | branch id, or how many claims the merge applied |
| `Hello { token }` | no | `Welcome`, or `Unauthorized` and the connection closes |

A missing token is `CutRequired`. A cursor older than the retention floor is
`BehindRetention` and the response contains no claims. The reader rebuilds from a sealed
cut (`SealCut`, then `Fetch` / `IterateKind`) and subscribes from that cut's version vector.

Wire version is the first byte of the payload and is currently `1`. A façade that does not
recognise the version closes the connection instead of guessing.
