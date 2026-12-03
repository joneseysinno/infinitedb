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

A missing token is `CutRequired`. A cursor older than the retention floor is
`BehindRetention` and the response contains no claims. The reader rebuilds from a sealed
cut (`SealCut`, then `Fetch` / `IterateKind`) and subscribes from that cut's version vector.

Wire version is the first byte of the payload and is currently `1`. A façade that does not
recognise the version closes the connection instead of guessing.
